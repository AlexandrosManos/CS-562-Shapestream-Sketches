"""Run engine.streaming_runner with profiling on (local `profiling` branch).

    python scripts_team/profile_run.py --profile-dir runs/prof/x -- \
        --source file --stream data/dblp/streams/full --engine exact --out runs/prof/x/out

Everything after "--" goes to streaming_runner unchanged. This wrapper
  * enables Spark's event log in <profile-dir>/eventlog (uncompressed JSON),
  * sets SHAPESTREAM_PROFILE_DIR so engine/profiling.py writes phases.jsonl,
  * labels the runner's own steps (feed, Kafka micro-batch, finish_epoch) and the
    epoch number from the outside, so streaming_runner.py itself is not edited.
With --no-profile only the event log and phase labels are left out (overhead check).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

KIT_DIR = Path(__file__).resolve().parents[1]


def setup_env(profile_dir: Path, profile: bool) -> None:
    """Must run before pyspark or engine.profiling is imported."""
    profile_dir.mkdir(parents=True, exist_ok=True)
    if not profile:
        os.environ.pop("SHAPESTREAM_PROFILE_DIR", None)
        return
    os.environ["SHAPESTREAM_PROFILE_DIR"] = str(profile_dir)
    log_dir = profile_dir / "eventlog"
    log_dir.mkdir(exist_ok=True)
    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        "--conf spark.eventLog.enabled=true "
        f"--conf spark.eventLog.dir=file://{log_dir.resolve()} "
        "--conf spark.eventLog.compress=false "
        "pyspark-shell")


def patch_runner(runner_mod, profiling) -> None:
    cls = runner_mod.StreamingRunner
    orig_init, orig_feed = cls.__init__, cls.feed
    orig_finish, orig_kafka = cls.finish_epoch, cls.on_kafka_batch

    def __init__(self, spark, *args, **kwargs):
        orig_init(self, spark, *args, **kwargs)
        profiling.set_epoch(spark, 0)

    def feed(self, events):
        with profiling.phase(self.spark, "runner.feed"):
            return orig_feed(self, events)

    def on_kafka_batch(self, batch_df, query_batch_id):
        with profiling.phase(self.spark, "runner.kafka_batch"):
            return orig_kafka(self, batch_df, query_batch_id)

    def finish_epoch(self, epoch, n_events, t0):
        with profiling.phase(self.spark, "runner.finish_epoch"):
            info = orig_finish(self, epoch, n_events, t0)
        profiling.record("epoch_end", epoch_closed=epoch, **info)
        profiling.set_epoch(self.spark, epoch + 1)
        return info

    cls.__init__, cls.feed = __init__, feed
    cls.finish_epoch, cls.on_kafka_batch = finish_epoch, on_kafka_batch


def main() -> None:
    argv = sys.argv[1:]
    runner_args = argv[argv.index("--") + 1:] if "--" in argv else []
    own = argv[:argv.index("--")] if "--" in argv else argv
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile-dir", required=True)
    ap.add_argument("--no-profile", action="store_true")
    a = ap.parse_args(own)

    setup_env(Path(a.profile_dir), not a.no_profile)
    if str(KIT_DIR) not in sys.path:
        sys.path.insert(0, str(KIT_DIR))
    from engine import profiling, streaming_runner

    if profiling.ENABLED:
        patch_runner(streaming_runner, profiling)
    try:
        streaming_runner.main(runner_args)
    finally:
        # stop Spark so the event log is closed (renamed from .inprogress)
        from pyspark import SparkContext
        if SparkContext._active_spark_context is not None:
            SparkContext._active_spark_context.stop()


if __name__ == "__main__":
    main()
