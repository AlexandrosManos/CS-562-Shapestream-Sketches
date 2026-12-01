"""Low-overhead phase profiling for the engine (local `profiling` branch).

Everything here is a no-op unless the environment variable SHAPESTREAM_PROFILE_DIR
is set, so normal runs are unchanged.

When it is set:
  * `phase(spark, name)` labels every Spark job started inside the block with the
    local properties `shapestream.phase` (nested names joined by "/") and
    `shapestream.epoch`, and sets the job description so the Spark UI shows it.
    Labels are attached to jobs Spark runs anyway, so no extra job is triggered.
  * the wall-clock time of each block is appended to <dir>/phases.jsonl.
  * `record(kind, **fields)` appends any other measurement (e.g. buckets rewritten).

Spark's event log (enabled by scripts_team/profile_run.py) carries the same local
properties on every job, so parse_eventlog.py can join the two by phase name.

Parameter overrides, read once from the environment (also only used when set):
  SHAPESTREAM_NUM_BUCKETS        number of hash buckets of SparkState (default 16)
  SHAPESTREAM_SHUFFLE_PARTITIONS spark.sql.shuffle.partitions (kit default 8)
"""
from __future__ import annotations

import json
import os
import threading
import time
from contextlib import contextmanager
from typing import Any, Iterator, Optional

PROFILE_DIR = os.environ.get("SHAPESTREAM_PROFILE_DIR") or None
ENABLED = PROFILE_DIR is not None

PHASE_KEY = "shapestream.phase"
EPOCH_KEY = "shapestream.epoch"

_lock = threading.Lock()
_context: dict[str, Any] = {}


def _emit(rec: dict) -> None:
    line = json.dumps(rec, default=str)
    with _lock:
        with open(os.path.join(PROFILE_DIR, "phases.jsonl"), "a", encoding="utf-8") as f:
            f.write(line + "\n")


def set_tag(spark, name: str, value: Any) -> None:
    """Tag all following jobs and records, e.g. set_tag(spark, "epoch", 1).

    Spark's local properties are per thread, and Structured Streaming calls
    foreachBatch on another thread, so phase() re-applies the tags on entry.
    """
    if not ENABLED:
        return
    _context[name] = value
    spark.sparkContext.setLocalProperty(f"shapestream.{name}", None if value is None else str(value))


def set_epoch(spark, epoch: Optional[int]) -> None:
    set_tag(spark, "epoch", epoch)


def _apply_tags(sc) -> None:
    for name, value in _context.items():
        sc.setLocalProperty(f"shapestream.{name}", None if value is None else str(value))


def record(kind: str, **fields: Any) -> None:
    """Append a free-form measurement, e.g. record("buckets", table=..., n=...)."""
    if not ENABLED:
        return
    _emit({"kind": kind, "t": time.time(), **_context, **fields})


@contextmanager
def phase(spark, name: str) -> Iterator[None]:
    """Label the Spark jobs run inside this block and time it on the driver."""
    if not ENABLED:
        yield
        return
    sc = spark.sparkContext
    _apply_tags(sc)
    parent = sc.getLocalProperty(PHASE_KEY)
    full = f"{parent}/{name}" if parent else name
    sc.setLocalProperty(PHASE_KEY, full)
    sc.setJobDescription(full)
    t_start = time.time()
    t0 = time.perf_counter()
    ok = False
    try:
        yield
        ok = True
    finally:
        wall = time.perf_counter() - t0
        sc.setLocalProperty(PHASE_KEY, parent)
        sc.setJobDescription(parent)
        _emit({"kind": "phase", "phase": full, "t_start": t_start, "wall_s": round(wall, 6),
               "ok": ok, **_context})


def num_buckets(default: int = 16) -> int:
    value = os.environ.get("SHAPESTREAM_NUM_BUCKETS")
    return int(value) if value else default


def apply_spark_overrides(spark) -> None:
    """Apply runtime SQL settings given in the environment (safe to call twice)."""
    value = os.environ.get("SHAPESTREAM_SHUFFLE_PARTITIONS")
    if value:
        spark.conf.set("spark.sql.shuffle.partitions", value)
