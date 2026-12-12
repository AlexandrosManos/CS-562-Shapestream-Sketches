"""Checkpoint 2 sketch engine used by the streaming runner."""

import logging
import math
import time
from functools import reduce

from pyspark.sql import DataFrame, Row, SparkSession, functions as F

from .cm_hash_hll import CmHashHLLManager
from .contracts import DEFAULT_DELETIONS, DELETION_STRATEGIES, StatsTuple
from .count_min import CountMinSketch, MultiplicitySketch
from .epoch_merge_hll import EpochMergeHLLManager
from .hll_sketches import RANK_BITS, HyperLogLog, validate_precision
from .memberships import GROUP_COLUMNS
from .sketch_deltas import packed_bin, sketch_deltas
from .spark_state import SparkState


LOG = logging.getLogger(__name__)


class SketchEngine:
    # Spark aggregates value frequencies into Count-Min cells; False sends one row per value key instead.
    value_cells = True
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
            value_cms = self.value_frequency_cms if self.value_cells else None
            deletion_cms = None if isinstance(self.hll, EpochMergeHLLManager) else self.hll.deletion_cms
            cells = {"value_cell": [], "hll_cell": []}
            groups = []
            with sketch_deltas(before, after, self.hll.p, value_cms, deletion_cms) as deltas:
                for row in deltas.toLocalIterator():
                    if row.family in cells:
                        cells[row.family].append((row.cell, row.added - row.removed))
                    elif row.family == "membership" and deletion_cms is not None:
                        groups.append(row)
                    elif row.family == "membership":
                        self._apply_group(row)
                    else:
                        self._apply_delta(row)
            self.value_frequency_cms.add_cells(cells["value_cell"])
            if deletion_cms is not None:
                # s2 checks removed bins against the deletion sketch, so its cells go in first.
                deletion_cms.add_cells(cells["hll_cell"])
                for row in groups:
                    self._apply_group(row)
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

    def _apply_group(self, row: Row) -> None:
        key = tuple(row.key)
        if isinstance(self.hll, EpochMergeHLLManager):
            if row.bins_added:
                self.hll.add_bins(key, row.bins_added)
            if len(key) < 3 and row.added != row.removed:
                self.hll.count_members(key, row.added - row.removed)
            if row.removed:
                self.hll.mark_dirty(key)
        else:
            self.hll.apply_group(key, row.added, row.removed, row.bins_added, row.bins_removed)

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
        frames = []
        for kind, columns in GROUP_COLUMNS.items():
            keys = [key for key in dirty if len(key) == len(columns)]
            if not keys:
                continue
            schema = ", ".join(f"{column} string" for column in columns)
            keys_df = self.state.session.createDataFrame(keys, schema)
            active = self.state.get_active_memberships(kind, keys_df)
            frames.append(active.select(F.array(*columns).alias("key"), "s"))
        if not frames:
            return {}
        # One Spark job for all three kinds; a group arrives as its packed occupied registers.
        occupied = (
            reduce(DataFrame.unionByName, frames)
            .select("key", packed_bin(self.hll.p)("s").alias("bin"))
            .groupBy("key", F.shiftright("bin", RANK_BITS).alias("register")).agg(F.max("bin").alias("bin"))
            .groupBy("key").agg(F.collect_list("bin").alias("bins"))
        )
        rebuilt = {}
        mask = (1 << RANK_BITS) - 1
        for row in occupied.toLocalIterator():
            hll = rebuilt[tuple(row.key)] = HyperLogLog(self.hll.p)
            for packed in row.bins:
                hll.registers[packed >> RANK_BITS] = packed & mask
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
                # Equal estimates do not prove that every entity has p; the exact member counts do.
                covered = self.hll.memberships(key) == self.hll.memberships(key[:1])
                if covered:
                    support = classes[key[0]]
                max_count = self.multiplicity.max_count(*key)
                properties[key] = (support, int(covered), max_count)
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
