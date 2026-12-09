"""Streaming runner (Member 1): drives an engine over the change stream.

Reads the events epoch by epoch with Spark Structured Streaming, feeds them to
an engine that follows `engine.contracts.BaseEngine`, and at the end of every
epoch writes `epoch<k>.json` (shapestream.common.write_stats) and updates
`run_info.json` ({"<k>": {latency_s, events_per_s, state_mb}}).

Run from the kit folder (inside the course container):

    python -m engine.streaming_runner --stream data/toy/streams/full --engine reference
    python -m engine.streaming_runner --stream data/dblp/streams/full --engine exact
    python -m engine.streaming_runner --stream data/dblp/streams/full --engine sketch --hll-p 12 --cm-width 4096 --deletions s2

Sketch settings: --deletions is one of the two deletion strategies of the
project description, "s1" (per-epoch HLL merge, the default) or "s2" (Count-Min
over entity hashes), the names run_experiments.py uses; "epoch_merge" and
"cm_hash" are accepted as aliases. The grid is the one of the project
description: --hll-p must be 10, 12 or 14, --cm-width 1024, 4096 or 16384 and
--cm-depth 4, unless
--allow-off-grid is given. --deletions exact runs the exact engine and ignores
the sketch settings, which may then be empty, so one command template can run
the whole grid, baseline included (run_experiments.py --runner-command):

    --engine sketch --hll-p {hll_p} --cm-width {cm_width} --deletions {strategy}
    baseline row: --hll-p '' --cm-width '' --deletions exact  -> exact engine

Output goes to runs/A1/<dataset>/<config>/ unless --out is given, with
<config> = "exact", "reference" or "sketch_p<P>_w<W>_<strategy>", so every
grid point has its own folder. The same string is written as meta.variant, so
the rows that evaluate.py appends to results_A.csv can be told apart.

run_info.json holds one entry per epoch ("0", "1", ...) and, for runs started
from the command line, a "config" entry with the settings of the run: engine,
sketch settings, source, Spark settings, CPU cores and every SHAPESTREAM_*
environment variable (the graph-state options of spark_state.py). If the
engine has a state_breakdown() method returning graph_bytes, sketch_bytes and
auxiliary_bytes, those numbers are added to every epoch entry.

Engine contract: an engine class is built as
`EngineClass(spark, **params)`, where params always holds `state_dir` and, for
the sketch engine, `hll_p`, `cm_width`, `cm_depth` and `deletions`.
state_dir is <out>/_state, and the runner empties it before every run, so
state from an earlier run never stays on disk. Removing old state while the
run goes on is the engine's job. For each epoch k the runner calls:

    process_batch(batch_df, batch_id)   once per non-empty micro-batch of epoch k
    on_epoch_end(k)                     if the engine defines it
    current_stats()                     -> (classes, properties, constraints)
    state_mb()                          -> float or None

batch_df has the EVENT_SCHEMA columns (seq included), only op in {'+', '-'},
and only events of epoch k. It is hash-partitioned by subject and sorted by
(s, seq) inside each partition, so the events of a subject are in seq order.
batch_id grows across the whole run (it does not restart at every epoch).

Kafka source (--source kafka) reads the topic written by
shapestream.replay_to_kafka. One micro-batch can hold the end of epoch k, the
{"op": "checkpoint", "epoch": k} markers and the start of epoch k+1, and the
partitions do not advance together. So the runner feeds only the rows of the
open epoch k, stages rows of later epochs in <out>/_pending/, and closes epoch
k once its marker has arrived on every partition of the topic. Then it feeds
the staged rows of k+1 before any newer ones.

A topic must hold exactly one replay of the stream, but reading it does not
remove anything, so many runs can share one replay: every run starts a fresh
streaming checkpoint and reads the topic from the start. With --replay the
runner replays --stream into --topic itself when the topic is empty or does
not exist, and reuses it when it already holds exactly one full replay
(events + one checkpoint marker per epoch and partition); any other message
count stops the run. The replay time is not part of the epoch latency.

    python -m engine.streaming_runner --source kafka --replay --topic toy-replay --stream data/toy/streams/full --engine exact

With Kafka, --stream gives the number of epochs and the dataset name, and
the latency of epoch k runs from the first micro-batch that carries epoch k (or
from the close of epoch k-1, if that is later) until epoch<k>.json is written.
"""
from __future__ import annotations

import argparse
import glob
import importlib
import json
import os
import shutil
import subprocess
import sys
import time
from collections import defaultdict
from typing import Any, Optional

KIT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if KIT_DIR not in sys.path:
    sys.path.insert(0, KIT_DIR)

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from shapestream.common import write_stats  # noqa: E402
from shapestream.spark_io import EVENT_SCHEMA, get_spark  # noqa: E402

TEAM = "A1"

# --engine name -> (module, class). Modules are imported only when selected,
# so the runner works before exact_engine.py / sketch_engine.py exist.
ENGINES = {
    "reference": ("engine.reference_engine", "ReferenceEngine"),
    "exact": ("engine.exact_engine", "ExactEngine"),
    "sketch": ("engine.sketch_engine", "SketchEngine"),
}


def make_engine(name: str, spark: SparkSession, **params: Any):
    """Build the engine selected with --engine (see the module docstring)."""
    if name not in ENGINES:
        raise ValueError(f"unknown engine {name!r}; choose one of {sorted(ENGINES)}")
    module, cls_name = ENGINES[name]
    try:
        mod = importlib.import_module(module)
    except ModuleNotFoundError as e:
        if e.name == module:
            raise SystemExit(f"--engine {name}: {module.replace('.', '/')}.py does not exist yet") from e
        raise
    return getattr(mod, cls_name)(spark, **params)


# Checkpoint 2 sketch settings (project description, variant A1).
# s1 = per-epoch HLL merge, s2 = Count-Min over entity hashes.
DELETION_STRATEGIES = ("s1", "s2")
DEFAULT_STRATEGY = "s1"
STRATEGY_ALIASES = {"epoch_merge": "s1", "cm_hash": "s2"}
EXACT_STRATEGY = "exact"
HLL_P_GRID = (10, 12, 14)
CM_WIDTH_GRID = (1024, 4096, 16384)
CM_DEPTH_GRID = (4,)
BREAKDOWN_FIELDS = ("graph_bytes", "sketch_bytes", "auxiliary_bytes")


def normalize_strategy(name: Optional[str]) -> str:
    """Deletion strategy name -> 's1' or 's2' (None means the default, s1)."""
    if name is None or not name.strip():
        return DEFAULT_STRATEGY
    key = name.strip().lower()
    key = STRATEGY_ALIASES.get(key, key)
    if key not in DELETION_STRATEGIES:
        raise ValueError(f"unknown deletion strategy {name!r}; use one of "
                         f"{', '.join(DELETION_STRATEGIES)} (aliases: {', '.join(STRATEGY_ALIASES)})")
    return key


def optional_int(text: str) -> Optional[int]:
    """argparse type: an integer, or an empty string for 'no value' (filled-in grid templates)."""
    text = text.strip()
    return int(text) if text else None


def resolve_engine(engine: str, deletions: Optional[str]) -> str:
    """--engine sketch --deletions exact is the exact baseline row of the grid."""
    if engine == "sketch" and deletions is not None and deletions.strip().lower() == EXACT_STRATEGY:
        return "exact"
    return engine


def check_sketch_grid(hll_p: Optional[int], cm_width: Optional[int], cm_depth: Optional[int]) -> None:
    """Reject sketch settings outside the grid of the project description."""
    for flag, value, grid in (("--hll-p", hll_p, HLL_P_GRID), ("--cm-width", cm_width, CM_WIDTH_GRID),
                              ("--cm-depth", cm_depth, CM_DEPTH_GRID)):
        if value not in grid:
            raise ValueError(f"{flag} {value} is not in the grid {list(grid)} "
                             "(use --allow-off-grid for a test run)")


def config_name(engine: str, hll_p: Optional[int] = None, cm_width: Optional[int] = None,
                deletions: Optional[str] = None) -> str:
    """Folder / variant name of one configuration, e.g. 'exact' or 'sketch_p12_w4096_s1'."""
    if engine != "sketch":
        return engine
    return f"sketch_p{hll_p}_w{cm_width}_{normalize_strategy(deletions)}"


def epoch_dirs(stream_dir: str) -> list[tuple[int, str]]:
    """The epoch=<k> folders of a stream, in ascending epoch order."""
    dirs = glob.glob(os.path.join(stream_dir, "epoch=*"))
    out = sorted((int(d.rsplit("=", 1)[1]), d) for d in dirs if os.path.isdir(d))
    if not out:
        raise FileNotFoundError(f"no epoch=<k> folders in {stream_dir}")
    return out


def dataset_name(stream_dir: str) -> str:
    """data/<dataset>/streams/<name> -> <dataset>; otherwise the folder name."""
    parts = os.path.normpath(os.path.abspath(stream_dir)).split(os.sep)
    if len(parts) >= 3 and parts[-2] == "streams":
        return parts[-3]
    return parts[-1]


def fresh_state_dir(out_dir: str) -> str:
    """Empty <out>/_state before a run and return its path for the engine."""
    state_dir = os.path.join(out_dir, "_state")
    shutil.rmtree(state_dir, ignore_errors=True)
    os.makedirs(state_dir)
    return state_dir


def stream_size(stream_dir: str) -> tuple[int, int]:
    """(events, epochs) of a stream folder: from manifest.json, or by counting lines."""
    manifest = os.path.join(stream_dir, "manifest.json")
    if os.path.exists(manifest):
        with open(manifest, encoding="utf-8") as f:
            epochs = json.load(f)["epochs"]
        return sum(int(e["events"]) for e in epochs), len(epochs)
    dirs = epoch_dirs(stream_dir)
    events = 0
    for _, path in dirs:
        for part in glob.glob(os.path.join(path, "part-*")):
            with open(part, encoding="utf-8") as f:
                events += sum(1 for line in f if line.strip())
    return events, len(dirs)


def topic_message_count(bootstrap: str, topic: str) -> Optional[tuple[int, int]]:
    """(messages, partitions) of a topic, or None if the topic does not exist."""
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        if topic not in admin.list_topics():
            return None
    finally:
        admin.close()
    consumer = KafkaConsumer(bootstrap_servers=bootstrap)
    try:
        parts = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or ())]
        ends, begins = consumer.end_offsets(parts), consumer.beginning_offsets(parts)
    finally:
        consumer.close()
    return sum(ends[p] - begins[p] for p in parts), len(parts)


def ensure_replayed(stream_dir: str, bootstrap: str, topic: str) -> str:
    """Make sure the topic holds exactly one replay of the stream.

    Replays the stream (replay_to_kafka --rate 0) when the topic is empty or
    missing and returns "replayed"; returns "reused" when the topic already
    holds one full replay; raises RuntimeError for any other message count.
    """
    events, epochs = stream_size(stream_dir)
    found = topic_message_count(bootstrap, topic)
    status = "reused"
    if found is None or found[0] == 0:
        subprocess.run([sys.executable, "-m", "shapestream.replay_to_kafka", "--stream", stream_dir,
                        "--topic", topic, "--bootstrap", bootstrap, "--rate", "0"],
                       cwd=KIT_DIR, check=True)
        found = topic_message_count(bootstrap, topic)
        status = "replayed"
    messages, partitions = found if found else (0, 0)
    expected = events + epochs * partitions
    if messages != expected:
        raise RuntimeError(f"topic {topic!r} holds {messages} messages, but one replay of {stream_dir} "
                           f"is {expected} ({events} events + {epochs} epochs x {partitions} partitions); "
                           "use a fresh topic")
    return status


def kafka_partitions(bootstrap: str, topic: str) -> set[int]:
    """Partition ids of a topic. The replayer sends a marker to each of them."""
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(bootstrap_servers=bootstrap)
    try:
        parts = consumer.partitions_for_topic(topic)
    finally:
        consumer.close()
    if not parts:
        raise RuntimeError(f"topic {topic!r} not found at {bootstrap}")
    return set(parts)


class StreamingRunner:
    """Feeds one engine epoch by epoch and writes the statistics and run info."""

    def __init__(self, spark: SparkSession, engine, out_dir: str, meta: dict,
                 order_by_seq: bool = True, max_files_per_trigger: Optional[int] = None,
                 run_config: Optional[dict] = None) -> None:
        self.spark = spark
        self.engine = engine
        self.out_dir = out_dir
        self.meta = dict(meta)
        self.order_by_seq = order_by_seq
        self.max_files_per_trigger = max_files_per_trigger
        self.next_batch_id = 0
        self.run_info: dict[str, dict] = {"config": dict(run_config)} if run_config else {}
        os.makedirs(out_dir, exist_ok=True)
        # Fresh streaming checkpoints on every run: with an old checkpoint the
        # file source thinks the files were already processed and reads nothing.
        self.chk_root = os.path.join(out_dir, "_chk")
        shutil.rmtree(self.chk_root, ignore_errors=True)
        # Kafka rows of epochs that are not open yet wait here as Parquet.
        self.pending_root = os.path.join(out_dir, "_pending")

    # Shared by every source
    def _prepare(self, events: DataFrame) -> DataFrame:
        """Keep the change events and put each subject's events in seq order."""
        events = events.filter(F.col("op").isin("+", "-"))
        if self.order_by_seq:
            events = events.repartition("s").sortWithinPartitions("s", "seq")
        return events

    def feed(self, events: DataFrame) -> int:
        """Pass one micro-batch of a single epoch to the engine; returns its size."""
        events = self._prepare(events).persist()
        try:
            n = events.count()
            if n:
                self.engine.process_batch(events, self.next_batch_id)
                self.next_batch_id += 1
        finally:
            events.unpersist()
        return n

    def finish_epoch(self, epoch: int, n_events: int, t0: float) -> dict:
        """Close an epoch: on_epoch_end, write epoch<k>.json, update run_info.json."""
        on_end = getattr(self.engine, "on_epoch_end", None)
        if callable(on_end):
            on_end(epoch)
        classes, properties, constraints = self.engine.current_stats()
        write_stats(os.path.join(self.out_dir, f"epoch{epoch}.json"),
                    {**self.meta, "epoch": epoch}, classes, properties, constraints)
        latency = time.perf_counter() - t0
        state_mb = self.engine.state_mb()
        info = {
            "latency_s": round(latency, 3),
            "events_per_s": round(n_events / latency) if latency > 0 else None,
            "state_mb": None if state_mb is None else round(float(state_mb), 3),
            "events": n_events,
            **self._state_breakdown(),
        }
        self.run_info[str(epoch)] = info
        self._write_run_info()
        print(f"epoch {epoch}: {n_events} events in {latency:.2f}s "
              f"({info['events_per_s']} events/s, state {info['state_mb']} MB)", flush=True)
        return info

    def _state_breakdown(self) -> dict:
        """graph/sketch/auxiliary bytes, if the engine has a state_breakdown() method."""
        method = getattr(self.engine, "state_breakdown", None)
        if not callable(method):
            return {}
        parts = method() or {}
        return {k: int(parts[k]) for k in BREAKDOWN_FIELDS if parts.get(k) is not None}

    def _write_run_info(self) -> None:
        path = os.path.join(self.out_dir, "run_info.json")
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.run_info, f, indent=1)
        os.replace(tmp, path)

    # File source: one availableNow query per epoch folder
    def run_files(self, stream_dir: str) -> dict:
        for epoch, path in epoch_dirs(stream_dir):
            n_events = 0

            def on_batch(batch_df: DataFrame, _query_batch_id: int) -> None:
                nonlocal n_events
                n_events += self.feed(batch_df)

            reader = self.spark.readStream.schema(EVENT_SCHEMA)
            if self.max_files_per_trigger:
                reader = reader.option("maxFilesPerTrigger", self.max_files_per_trigger)
            t0 = time.perf_counter()
            query = (reader.json(path)
                     .writeStream.foreachBatch(on_batch)
                     .option("checkpointLocation", os.path.join(self.chk_root, f"epoch={epoch}"))
                     .trigger(availableNow=True)
                     .start())
            query.awaitTermination()
            self.finish_epoch(epoch, n_events, t0)
        return self.run_info

    # Kafka source: one query for the whole run, epochs split by the markers
    def run_kafka(self, bootstrap: str, topic: str, num_epochs: int, first_epoch: int = 0,
                  partitions: Optional[set[int]] = None, starting_offsets: str = "earliest",
                  max_offsets_per_trigger: Optional[int] = None,
                  timeout_s: Optional[float] = None) -> dict:
        self.reset_kafka(num_epochs, first_epoch, partitions, bootstrap, topic)
        reader = (self.spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", bootstrap)
                  .option("subscribe", topic)
                  .option("startingOffsets", starting_offsets))
        if max_offsets_per_trigger:
            reader = reader.option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        events = (reader.load()
                  .select("partition",
                          F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
                  .select("partition", "e.*"))
        query = (events.writeStream.foreachBatch(self.on_kafka_batch)
                 .option("checkpointLocation", os.path.join(self.chk_root, "kafka"))
                 .start())
        deadline = time.monotonic() + timeout_s if timeout_s else None
        try:
            while not self.kafka_done:
                if query.awaitTermination(1):
                    break
                if deadline is not None and time.monotonic() > deadline:
                    raise TimeoutError(
                        f"stopped after {timeout_s}s: epoch {self.current_epoch} is still open, "
                        f"markers seen on partitions {sorted(self.markers[self.current_epoch])}")
        finally:
            query.stop()
        if not self.kafka_done:
            raise RuntimeError(f"the Kafka query ended with epoch {self.current_epoch} still open")
        shutil.rmtree(self.pending_root, ignore_errors=True)
        return self.run_info

    def reset_kafka(self, num_epochs: int, first_epoch: int = 0,
                    partitions: Optional[set[int]] = None,
                    bootstrap: Optional[str] = None, topic: Optional[str] = None) -> None:
        """Start a Kafka run: `first_epoch` is open and nothing is staged."""
        self.current_epoch = first_epoch
        self.last_epoch = first_epoch + num_epochs - 1
        self.partitions = set(partitions) if partitions else None
        self.kafka_source = (bootstrap, topic)
        self.markers: dict[int, set[int]] = defaultdict(set)
        self.epoch_events: dict[int, int] = defaultdict(int)
        self.first_seen: dict[int, float] = {}
        self.closed_at: dict[int, float] = {}
        self.staged: set[int] = set()
        self.all_closed = False
        self.kafka_done = False
        shutil.rmtree(self.pending_root, ignore_errors=True)

    def on_kafka_batch(self, batch_df: DataFrame, _query_batch_id: int) -> None:
        """foreachBatch of the Kafka query: split one micro-batch by epoch."""
        if self.all_closed:
            return
        started = time.perf_counter()
        batch = batch_df.persist()
        try:
            summary = batch.groupBy("epoch", "op", "partition").count().collect()
            event_epochs = set()
            for r in summary:
                if r["epoch"] is None:
                    continue
                self.first_seen.setdefault(r["epoch"], started)
                if r["op"] == "checkpoint":
                    self.markers[r["epoch"]].add(r["partition"])
                else:
                    event_epochs.add(r["epoch"])
            late = sorted(e for e in event_epochs if e < self.current_epoch)
            if late:
                raise RuntimeError(f"events of closed epoch(s) {late} arrived; "
                                   "replay into a fresh topic")

            events = batch.filter(F.col("op") != "checkpoint").select(*EVENT_SCHEMA.fieldNames())
            for epoch in sorted(event_epochs):
                rows = events.filter(F.col("epoch") == epoch)
                if epoch == self.current_epoch:
                    self.epoch_events[epoch] += self.feed(rows)
                else:
                    rows.write.mode("append").parquet(self._pending_dir(epoch))
                    self.staged.add(epoch)

            if self.partitions is None and summary:
                self.partitions = kafka_partitions(*self.kafka_source)
            self._close_ready_epochs()
        finally:
            batch.unpersist()
        self.kafka_done = self.all_closed

    def _close_ready_epochs(self) -> None:
        """Close the open epoch while its marker has arrived on every partition."""
        while self.partitions and self.markers[self.current_epoch] >= self.partitions:
            epoch = self.current_epoch
            t0 = max(self.first_seen[epoch], self.closed_at.get(epoch - 1, float("-inf")))
            self.finish_epoch(epoch, self.epoch_events[epoch], t0)
            self.closed_at[epoch] = time.perf_counter()
            shutil.rmtree(self._pending_dir(epoch), ignore_errors=True)
            if epoch == self.last_epoch:
                self.all_closed = True
                return
            self.current_epoch = epoch + 1
            if self.current_epoch in self.staged:
                staged = self.spark.read.parquet(self._pending_dir(self.current_epoch))
                self.epoch_events[self.current_epoch] += self.feed(staged)

    def _pending_dir(self, epoch: int) -> str:
        return os.path.join(self.pending_root, f"epoch{epoch}")


def describe_run(a: argparse.Namespace, dataset: str, spark: SparkSession) -> dict:
    """The settings of one command-line run, stored as run_info.json["config"]."""
    conf = spark.sparkContext.getConf()
    config: dict[str, Any] = {
        "engine": a.engine,
        "dataset": dataset,
        "source": a.source,
        "stream": a.stream,
        "order_by_seq": not a.no_seq_order,
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "cpu_cores": os.cpu_count(),
        "spark": {
            "version": spark.version,
            "master": conf.get("spark.master"),
            "driver_memory": conf.get("spark.driver.memory"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        },
        "env": {k: v for k, v in sorted(os.environ.items()) if k.startswith("SHAPESTREAM_")},
    }
    if a.engine == "sketch":
        config["sketch"] = {"hll_p": a.hll_p, "cm_width": a.cm_width, "cm_depth": a.cm_depth,
                            "deletions": a.deletions, "allow_off_grid": a.allow_off_grid}
    if a.source == "kafka":
        config["kafka"] = {"topic": a.topic, "partitions": a.partitions,
                           "starting_offsets": a.starting_offsets,
                           "max_offsets_per_trigger": a.max_offsets_per_trigger,
                           "replay": getattr(a, "replay_status", None)}
    else:
        config["max_files_per_trigger"] = a.max_files_per_trigger
    return config


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--source", choices=["file", "kafka"], default="file")
    ap.add_argument("--stream", help="e.g. data/toy/streams/full (required for the file source)")
    ap.add_argument("--dataset", help="dataset name in meta (default: taken from --stream)")
    ap.add_argument("--engine", choices=sorted(ENGINES), default="exact")
    ap.add_argument("--hll-p", type=optional_int, default=12, help="sketch engine: HLL precision")
    ap.add_argument("--cm-width", type=optional_int, default=1 << 12, help="sketch engine: Count-Min width")
    ap.add_argument("--cm-depth", type=optional_int, default=4, help="sketch engine: Count-Min depth")
    ap.add_argument("--deletions", default=None,
                    help="sketch engine: s1 = per-epoch HLL merge (default), s2 = Count-Min over "
                         "entity hashes; aliases epoch_merge, cm_hash; "
                         "'exact' runs the exact engine")
    ap.add_argument("--allow-off-grid", action="store_true",
                    help="accept sketch settings outside the project grid (test runs only)")
    ap.add_argument("--out", help="output folder (default: runs/A1/<dataset>/<config>)")
    ap.add_argument("--variant", help="meta.variant (default: the config name)")
    ap.add_argument("--max-files-per-trigger", type=int, default=None)
    ap.add_argument("--no-seq-order", action="store_true",
                    help="skip the per-subject seq sort of each micro-batch")
    ap.add_argument("--driver-memory", default=None)
    kafka = ap.add_argument_group("Kafka source")
    kafka.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    kafka.add_argument("--topic", default="kg-changes")
    kafka.add_argument("--num-epochs", type=int, help="epochs to read (default: from --stream)")
    kafka.add_argument("--first-epoch", type=int, default=0)
    kafka.add_argument("--partitions", type=int, help="partitions of the topic (default: ask Kafka)")
    kafka.add_argument("--starting-offsets", default="earliest")
    kafka.add_argument("--max-offsets-per-trigger", type=int, default=None)
    kafka.add_argument("--timeout", type=float, default=None, help="give up after this many seconds")
    kafka.add_argument("--replay", action="store_true",
                       help="replay --stream into --topic first if the topic is empty; reuse it if it "
                            "already holds exactly one full replay")
    return ap.parse_args(argv)


def main(argv: Optional[list[str]] = None) -> None:
    a = parse_args(argv)
    if a.source == "file" and not a.stream:
        raise SystemExit("--source file needs --stream")
    num_epochs = a.num_epochs or (len(epoch_dirs(a.stream)) if a.stream else None)
    if a.source == "kafka" and not num_epochs:
        raise SystemExit("--source kafka needs --stream or --num-epochs")
    a.replay_status = None
    if a.replay:
        if a.source != "kafka" or not a.stream:
            raise SystemExit("--replay needs --source kafka and --stream")
        try:
            a.replay_status = ensure_replayed(a.stream, a.bootstrap, a.topic)
        except RuntimeError as e:
            raise SystemExit(str(e)) from e
    dataset = a.dataset or (dataset_name(a.stream) if a.stream else None)
    if not dataset:
        raise SystemExit("give --dataset when there is no --stream")
    a.engine = resolve_engine(a.engine, a.deletions)
    if a.engine == "sketch":
        missing = [flag for flag, value in (("--hll-p", a.hll_p), ("--cm-width", a.cm_width),
                                            ("--cm-depth", a.cm_depth)) if value is None]
        if missing:
            raise SystemExit(f"the sketch engine needs a value for {', '.join(missing)}")
        try:
            a.deletions = normalize_strategy(a.deletions)
            if not a.allow_off_grid:
                check_sketch_grid(a.hll_p, a.cm_width, a.cm_depth)
        except ValueError as e:
            raise SystemExit(str(e)) from e
    config = config_name(a.engine, a.hll_p, a.cm_width, a.deletions)
    out_dir = a.out or os.path.join("runs", TEAM, dataset, config)

    params: dict[str, Any] = {"state_dir": fresh_state_dir(out_dir)}
    if a.engine == "sketch":
        params.update(hll_p=a.hll_p, cm_width=a.cm_width, cm_depth=a.cm_depth, deletions=a.deletions)

    spark = get_spark(f"streaming_runner-{config}", a.driver_memory)
    engine = make_engine(a.engine, spark, **params)
    runner = StreamingRunner(spark, engine, out_dir,
                             {"team": TEAM, "variant": a.variant or config, "dataset": dataset},
                             order_by_seq=not a.no_seq_order,
                             max_files_per_trigger=a.max_files_per_trigger,
                             run_config=describe_run(a, dataset, spark))
    if a.source == "file":
        runner.run_files(a.stream)
    else:
        runner.run_kafka(a.bootstrap, a.topic, num_epochs, a.first_epoch,
                         set(range(a.partitions)) if a.partitions else None,
                         a.starting_offsets, a.max_offsets_per_trigger, a.timeout)
    print(f"wrote {out_dir}/epoch*.json and {out_dir}/run_info.json")


if __name__ == "__main__":
    main()
