"""Time and profile batch re-extraction (gold_shapes.batch_stats) per epoch.

    python scripts_team/profile_batch.py --data data/dblp --profile-dir runs/prof/b \
        --repeats 1 --driver-memory 4g

Same measurement as benchmark_batch.py (time of batch_stats on one snapshot,
snapshot listing excluded), plus Spark's event log and the tags epoch/rep, so
parse_eventlog.py can break each extraction down by gold_shapes.py line.
Writes <profile-dir>/batch.json in the benchmark_batch.py format.
kit/shapestream/ is only imported, never changed.
"""
from __future__ import annotations

import argparse
import json
import statistics as st
import sys
import time
from pathlib import Path

KIT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(KIT_DIR / "scripts_team"))
from profile_run import setup_env  # noqa: E402


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--data", required=True)
    ap.add_argument("--profile-dir", required=True)
    ap.add_argument("--repeats", type=int, default=1)
    ap.add_argument("--epochs", type=int, nargs="+")
    ap.add_argument("--driver-memory")
    ap.add_argument("--no-profile", action="store_true")
    a = ap.parse_args()

    out = Path(a.profile_dir)
    setup_env(out, not a.no_profile)
    if str(KIT_DIR) not in sys.path:
        sys.path.insert(0, str(KIT_DIR))
    from engine import profiling
    from shapestream.gold_shapes import batch_stats
    from shapestream.spark_io import get_spark

    snaps = Path(a.data) / "snapshots"
    epochs = sorted(int(p.name.split("=", 1)[1]) for p in snaps.glob("snap=*") if p.is_dir())
    if a.epochs:
        epochs = [k for k in epochs if k in a.epochs]

    spark = get_spark("profile_batch", a.driver_memory)
    profiling.apply_spark_overrides(spark)
    timings = {}
    try:
        for k in epochs:
            profiling.set_epoch(spark, k)
            values = []
            for r in range(a.repeats):
                profiling.set_tag(spark, "rep", r)
                t = spark.read.parquet(str(snaps / f"snap={k}"))
                t0 = time.perf_counter()
                with profiling.phase(spark, "batch.batch_stats"):
                    batch_stats(t)
                values.append(time.perf_counter() - t0)
            timings[str(k)] = {"mean_s": st.mean(values), "min_s": min(values),
                               "max_s": max(values), "runs_s": values}
            print(f"batch epoch {k}: mean {st.mean(values):.2f}s over {len(values)}", flush=True)
    finally:
        spark.stop()
    (out / "batch.json").write_text(json.dumps(timings, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
