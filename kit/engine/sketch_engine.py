"""Checkpoint 2 sketch engine used by the streaming runner."""

import logging
import math
import time

from pyspark.sql import DataFrame, Row, SparkSession, functions as F

from .cm_hash_hll import CmHashHLLManager
from .contracts import DEFAULT_DELETIONS, DELETION_STRATEGIES, StatsTuple
from .count_min import CountMinSketch, MultiplicitySketch
from .epoch_merge_hll import EpochMergeHLLManager
from .hll_sketches import HyperLogLog, validate_precision
from .memberships import GROUP_COLUMNS
from .sketch_deltas import sketch_deltas, subject_bin
from .spark_state import SparkState


LOG = logging.getLogger(__name__)


class SketchEngine:
    def __init__(
        self, spark: SparkSession, state_dir: str | None = None, hll_p: int = 10,
        cm_width: int = 1024, cm_depth: int = 4, deletions: str | None = None,
    ) -> None:
        strategy = DEFAULT_DELETIONS if deletions is None else deletions
        strategy = {"s1": "epoch_merge", "s2": "cm_hash"}.get(strategy, strategy)
        if strategy not in DELETION_STRATEGIES:
            raise ValueError(f"Unknown sketch deletion strategy: {strategy!r}")
        validate_precision(hll_p)

        self.value_frequency_cms = CountMinSketch(cm_width, cm_depth)
        self.multiplicity = MultiplicitySketch(cm_width, cm_depth)
        if strategy == "epoch_merge":
            self.hll = EpochMergeHLLManager(hll_p)
        else:
            self.hll = CmHashHLLManager(
                hll_p, cm_width, cm_depth, deletion_cms_factory=CountMinSketch,
            )
        # Parquet sizes look far smaller than the in-memory join tables, so Spark broadcasts entity_types.
        spark.conf.set("spark.sql.sources.fileCompressionFactor", "10")
        self.state = SparkState(spark, state_dir=state_dir)
        self._last_batch_id: int | None = None
        self._failed = False

    def _check_state(self) -> None:
        if self._failed:
            raise RuntimeError("A batch failed. Replay the stream with a fresh SketchEngine.")

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        self._check_state()
        if self._last_batch_id is not None and batch_id <= self._last_batch_id:
            return

        try:
            before, after = self.state.apply_batch(batch_df)
            with sketch_deltas(before, after, self.hll.p) as deltas:
                for row in deltas.toLocalIterator():
                    self._apply_delta(row)
            # The lazy delta query still needs both versions of the Parquet buckets.
            self.state.cleanup()
        except Exception:
            # Graph state and driver sketches may now represent different batches.
            self._failed = True
            raise
        self._last_batch_id = batch_id

    def _apply_delta(self, row: Row) -> None:
        key = tuple(row.key)
        if row.family == "value":
            self.value_frequency_cms.update(key, row.added - row.removed)
        elif row.family == "multiplicity":
            self.multiplicity.update(*key, row.added - row.removed)
        else:
            register, rank = row.bin
            self._update_membership(key, register, rank, row.added, row.removed)

    def _update_membership(self, key: tuple[str, ...], register: int, rank: int,
                           added: int, removed: int) -> None:
        if isinstance(self.hll, EpochMergeHLLManager):
            if added:
                self.hll.add_bin(key, register, rank)
            if removed:
                self.hll.mark_dirty(key)
        else:
            if added:
                self.hll.add_bin(key, register, rank, added)
            if removed:
                self.hll.delete_bin(key, register, rank, removed)

    def on_epoch_end(self, epoch: int) -> None:
        self._check_state()
        if isinstance(self.hll, EpochMergeHLLManager):
            dirty = set(self.hll.dirty_keys)
            start = time.perf_counter()
            rebuilt = self._rebuild_dirty_groups(dirty)
            empty_hll = HyperLogLog(self.hll.p)
            self.hll.end_epoch_cleanup(lambda key: rebuilt.get(key, empty_hll))
            for key in dirty - rebuilt.keys():
                del self.hll.saved_hlls[key]
            if dirty:
                LOG.info("Epoch %d rebuilt %d dirty groups in %.3fs",
                         epoch, len(dirty), time.perf_counter() - start)

        self.multiplicity.retain(self.hll.keys())

    def _rebuild_dirty_groups(self, dirty: set[tuple[str, ...]]) -> dict[tuple[str, ...], HyperLogLog]:
        rebuilt = {}
        find_bin = subject_bin(self.hll.p)
        for kind, columns in GROUP_COLUMNS.items():
            keys = [key for key in dirty if len(key) == len(columns)]
            if not keys:
                continue
            schema = ", ".join(f"{column} string" for column in columns)
            keys_df = self.state.session.createDataFrame(keys, schema)
            active = self.state.get_active_memberships(kind, keys_df)
            occupied = (
                active.withColumn("bin", find_bin("s"))
                .select(*columns, "bin.register", "bin.rank")
                .groupBy(*columns, "register").agg(F.max("rank").alias("rank"))
            )
            # Spark returns one row per occupied register, with no subject IDs.
            for row in occupied.toLocalIterator():
                key = tuple(row[column] for column in columns)
                if key not in rebuilt:
                    rebuilt[key] = HyperLogLog(self.hll.p)
                rebuilt[key].registers[row.register] = row.rank
        return rebuilt

    def current_stats(self) -> StatsTuple:
        """Publish integer supports and enforce the class/property/constraint hierarchy."""
        self._check_state()
        estimates = {
            key: math.floor(self.hll.estimate(key) + 0.5)
            for key in self.hll.keys()
        }
        classes = {key[0]: count for key, count in estimates.items() if len(key) == 1 and count}
        properties = {}
        for key, count in estimates.items():
            if len(key) != 2:
                continue
            support = min(count, classes.get(key[0], 0))
            if support:
                max_count = self.multiplicity.max_count(*key)
                properties[key] = (support, int(support == classes[key[0]]), max_count)
        constraints = {}
        for key, count in estimates.items():
            if len(key) == 3 and key[:2] in properties:
                support = min(count, properties[key[:2]][0])
                if support:
                    constraints[key] = support
        return classes, properties, constraints

    def state_breakdown(self) -> dict[str, int]:
        """Size of active graph files, retained sketch arrays, and logical metadata."""
        self._check_state()
        sketch_bytes = self.value_frequency_cms.state_bytes() + self.multiplicity.state_bytes()
        auxiliary_bytes = self.multiplicity.metadata_bytes()
        if isinstance(self.hll, EpochMergeHLLManager):
            sketch_bytes += self.hll.byte_size()
            auxiliary_bytes += self.hll.metadata_bytes()
        else:
            sketch_bytes += self.hll.deletion_cms.state_bytes()
            auxiliary_bytes += self.hll.byte_size()
        return {
            "graph_bytes": self.state.state_bytes(),
            "sketch_bytes": sketch_bytes,
            "auxiliary_bytes": auxiliary_bytes,
        }

    def state_mb(self) -> float:
        return sum(self.state_breakdown().values()) / (1024 ** 2)
