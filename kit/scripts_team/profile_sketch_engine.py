"""Per-epoch phase timings of the sketch engine, plus a pure-Python micro-benchmark of the driver sketches."""
from __future__ import annotations
import argparse
import csv
import random
import shutil
import sys
import tempfile
import time
import timeit
from pathlib import Path


KIT_DIR = Path(__file__).resolve().parents[1]
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

from engine.count_min import CountMinSketch, MultiplicitySketch  # noqa: E402
from engine.hll_sketches import register_and_rank  # noqa: E402
from engine.epoch_merge_hll import EpochMergeHLLManager  # noqa: E402
from engine.sketch_deltas import sketch_deltas  # noqa: E402
from engine.sketch_engine import SketchEngine  # noqa: E402
from engine.streaming_runner import TEAM, StreamingRunner, dataset_name, fresh_state_dir  # noqa: E402
from shapestream.spark_io import get_spark  # noqa: E402


FAMILIES = ("value", "multiplicity", "membership")
PHASES = ("apply_batch", "deltas_enter", "iter_wait", *(f"apply_{f}" for f in FAMILIES),
          "loop_other", "deltas_exit", "cleanup", "on_epoch_end", "rebuild_dirty", "current_stats")
# Phases inside the runner's latency window; rebuild_dirty is part of on_epoch_end.
IN_LATENCY = tuple(p for p in PHASES if p != "rebuild_dirty")
FIELDS = (
    "dataset", "deletions", "hll_p", "cm_width", "epoch", "batches", "events", "latency_s",
    *(f"{p}_s" for p in PHASES), "engine_s", "runner_overhead_s", "feed_prepare_count_s", "runner_other_s",
    "state_mb_s", *(f"rows_{f}" for f in FAMILIES), *(f"us_per_row_{f}" for f in FAMILIES), "us_per_row_wait",
    "dirty_groups", "state_mb", "spark_start_s", "engine_init_s", "runner_init_s",
)


def _fresh() -> dict:
    t = {f"{p}_s": 0.0 for p in PHASES}
    t.update({f"rows_{f}": 0 for f in FAMILIES}, batches=0, dirty_groups=0, feed_s=0.0, process_s=0.0)
    return t


class ProfiledSketchEngine(SketchEngine):
    """SketchEngine with the same control flow and wall-clock timers around each phase."""

    def __init__(self, spark, **params):
        super().__init__(spark, **params)
        self.cur = _fresh()
        self.epochs = []

    def process_batch(self, batch_df, batch_id: int) -> None:
        self._check_state()
        if self._last_batch_id is not None and batch_id <= self._last_batch_id:
            return

        clock, t = time.perf_counter, self.cur
        start = clock()
        try:
            t0 = clock()
            before, after = self.state.apply_batch(batch_df)
            t1 = clock()
            t["apply_batch_s"] += t1 - t0
            value_cms = self.value_frequency_cms if self.value_cells else None
            deletion_cms = None if isinstance(self.hll, EpochMergeHLLManager) else self.hll.deletion_cms
            cells = {"value_cell": [], "hll_cell": []}
            groups = []
            family_of = {"value_cell": "value", "hll_cell": "membership"}
            with sketch_deltas(before, after, self.hll.p, value_cms, deletion_cms) as deltas:
                t2 = clock()
                t["deltas_enter_s"] += t2 - t1
                apply, rows = dict.fromkeys(FAMILIES, 0.0), dict.fromkeys(FAMILIES, 0)
                it = iter(deltas.toLocalIterator())
                wait = clock() - t2
                while True:
                    a = clock()
                    row = next(it, None)
                    b = clock()
                    wait += b - a
                    if row is None:
                        break
                    family = family_of.get(row.family, row.family)
                    if row.family in cells:
                        cells[row.family].append((row.cell, row.added - row.removed))
                    elif row.family == "membership" and deletion_cms is not None:
                        groups.append(row)
                    elif row.family == "membership":
                        self._apply_group(row)
                    else:
                        self._apply_delta(row)
                    apply[family] += clock() - b
                    rows[family] += 1
                t3 = clock()
                t["iter_wait_s"] += wait
                t["loop_other_s"] += (t3 - t2) - wait - sum(apply.values())
            c = clock()
            self.value_frequency_cms.add_cells(cells["value_cell"])
            apply["value"] += clock() - c
            c = clock()
            if deletion_cms is not None:
                deletion_cms.add_cells(cells["hll_cell"])
                for row in groups:
                    self._apply_group(row)
            apply["membership"] += clock() - c
            for f in FAMILIES:
                t[f"apply_{f}_s"] += apply[f]
                t[f"rows_{f}"] += rows[f]
            t3 = clock()
            t4 = clock()
            t["deltas_exit_s"] += t4 - t3
            self.state.cleanup()
            t["cleanup_s"] += clock() - t4
        except Exception:
            self._failed = True
            raise
        self._last_batch_id = batch_id
        t["batches"] += 1
        t["process_s"] += clock() - start

    def on_epoch_end(self, epoch: int) -> None:
        self.cur["epoch"] = epoch
        self.cur["dirty_groups"] = len(getattr(self.hll, "dirty_keys", ()))
        start = time.perf_counter()
        super().on_epoch_end(epoch)
        self.cur["on_epoch_end_s"] += time.perf_counter() - start

    def _rebuild_dirty_groups(self, dirty):
        start = time.perf_counter()
        rebuilt = super()._rebuild_dirty_groups(dirty)
        self.cur["rebuild_dirty_s"] += time.perf_counter() - start
        return rebuilt

    def current_stats(self):
        start = time.perf_counter()
        stats = super().current_stats()
        self.cur["current_stats_s"] += time.perf_counter() - start
        return stats

    def state_mb(self) -> float:
        start = time.perf_counter()
        mb = super().state_mb()
        self.cur["state_mb_s"] = time.perf_counter() - start
        self.cur["state_mb"] = round(mb, 3)
        # The runner calls state_mb last in every epoch.
        self.epochs.append(self.cur)
        self.cur = _fresh()
        return mb


class ProfiledRunner(StreamingRunner):
    """Adds the wall time of feed(), so its persist+count can be split from the engine call."""

    def feed(self, events) -> int:
        start = time.perf_counter()
        n = super().feed(events)
        self.engine.cur["feed_s"] += time.perf_counter() - start
        return n


def _rows(engine: ProfiledSketchEngine, run_info: dict, base: dict) -> list[dict]:
    out = []
    for t in engine.epochs:
        info = run_info[str(t["epoch"])]
        engine_s = sum(t[f"{p}_s"] for p in IN_LATENCY)
        overhead = info["latency_s"] - engine_s
        feed_extra = t["feed_s"] - t["process_s"]
        row = {**base, **{k: v for k, v in t.items() if k in FIELDS}}
        row.update(
            events=info["events"], latency_s=info["latency_s"], engine_s=engine_s,
            runner_overhead_s=overhead, feed_prepare_count_s=feed_extra, runner_other_s=overhead - feed_extra,
            us_per_row_wait=1e6 * t["iter_wait_s"] / max(1, sum(t[f"rows_{f}"] for f in FAMILIES)),
        )
        for f in FAMILIES:
            row[f"us_per_row_{f}"] = 1e6 * t[f"apply_{f}_s"] / t[f"rows_{f}"] if t[f"rows_{f}"] else 0.0
        out.append({k: round(v, 4) if isinstance(v, float) else v for k, v in row.items()})
    return out


def run(stream: str, out_csv: str, hll_p: int = 12, cm_width: int = 4096, deletions: str = "s1",
        driver_memory: str | None = None) -> list[dict]:
    dataset = dataset_name(stream)
    work = tempfile.mkdtemp(prefix="profile_sketch_")
    try:
        t0 = time.perf_counter()
        spark = get_spark(f"profile_sketch-{dataset}", driver_memory)
        t1 = time.perf_counter()
        engine = ProfiledSketchEngine(spark, state_dir=fresh_state_dir(work), hll_p=hll_p,
                                      cm_width=cm_width, deletions=deletions)
        t2 = time.perf_counter()
        runner = ProfiledRunner(spark, engine, work, {"team": TEAM, "variant": "profile", "dataset": dataset})
        t3 = time.perf_counter()
        run_info = runner.run_files(stream)
        n_stats = len(list(Path(work).glob("epoch*.json")))
        if n_stats != len(engine.epochs):
            raise AssertionError(f"{n_stats} epoch*.json files for {len(engine.epochs)} profiled epochs")
    finally:
        shutil.rmtree(work, ignore_errors=True)

    base = {"dataset": dataset, "deletions": deletions, "hll_p": hll_p, "cm_width": cm_width,
            "spark_start_s": t1 - t0, "engine_init_s": t2 - t1, "runner_init_s": t3 - t2}
    rows = _rows(engine, run_info, base)
    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    return rows


def micro(out_csv: str, n_keys: int = 20000, number: int = 50000) -> list[dict]:
    from pyspark.sql import Row

    rng = random.Random(0)
    schema = "https://dblp.org/rdf/schema#"
    classes = [schema + c for c in ("Publication", "Article", "Inproceedings", "Person", "Book")]
    props = [schema + p for p in ("title", "authoredBy", "yearOfPublication", "publishedIn", "primaryElectronicEdition")]
    values = [
        (rng.choice(classes), rng.choice(props),
         f"A study of {rng.getrandbits(48):x} streaming graph sketches, part {i}", "literal",
         "http://www.w3.org/2001/XMLSchema#string", None) if i % 2 else
        (rng.choice(classes), rng.choice(props), f"https://dblp.org/pid/{rng.randrange(10**6)}-{i}", "iri", None, None)
        for i in range(n_keys)
    ]
    subjects = [f"https://dblp.org/rec/conf/x/{i}" for i in range(n_keys)]
    rows = [Row(family="value", key=list(k), bin=None, added=1, removed=0) for k in values]

    def bench(op, width, fn):
        seconds = min(timeit.repeat(fn, number=number, repeat=3))
        return {"op": op, "width": width, "depth": 4, "us_per_op": round(1e6 * seconds / number, 3)}

    def cycle(items):
        it = iter(items * (number * 3 // len(items) + 2))
        return lambda: next(it)

    out = []
    for width in (1024, 4096, 16384):
        cms = CountMinSketch(width, 4)
        nxt = cycle(values)
        out.append(bench("cms.update(+1)", width, lambda: cms.update(nxt(), 1)))
        for key in values:
            cms.update(key, 10 ** 6)
        nxt = cycle(values)
        out.append(bench("cms.update(-1)", width, lambda: cms.update(nxt(), -1)))
        nxt = cycle(values)
        out.append(bench("cms.estimate", width, lambda: cms.estimate(nxt())))
        nxt = cycle(values)
        out.append(bench("cms._positions", width, lambda: cms._positions(nxt())))
        mult = MultiplicitySketch(width, 4)
        groups = cycle([(c, p, str(k)) for c in classes for p in props for k in range(1, 9)])
        out.append(bench("multiplicity.update(+1)", width, lambda: mult.update(*groups(), 1)))
    nxt = cycle(subjects)
    out.append(bench("register_and_rank(p=12)", "", lambda: register_and_rank(nxt(), 12)))
    nxt = cycle(rows)

    def row_access():
        row = nxt()
        return row.family, tuple(row.key), row.added - row.removed

    out.append(bench("Row field access + tuple(key)", "", row_access))
    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=("op", "width", "depth", "us_per_op"))
        writer.writeheader()
        writer.writerows(out)
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stream", help="stream folder, e.g. data/dblp/streams/full")
    ap.add_argument("--out", help="CSV to write (default results/timing/micro.csv with --micro)")
    ap.add_argument("--hll-p", type=int, default=12)
    ap.add_argument("--cm-width", type=int, default=4096)
    ap.add_argument("--deletions", default="s1")
    ap.add_argument("--driver-memory")
    ap.add_argument("--micro", action="store_true", help="pure-Python micro-benchmark of the driver sketches")
    a = ap.parse_args(argv)
    if a.micro:
        out = a.out or str(KIT_DIR / "results" / "timing" / "micro.csv")
        for r in micro(out):
            print(f"{r['op']:<32} w={r['width']:<6} {r['us_per_op']:>8} us/op")
        print(f"wrote {out}")
        return
    if not a.stream or not a.out:
        ap.error("--stream and --out are required without --micro")
    for r in run(a.stream, a.out, a.hll_p, a.cm_width, a.deletions, a.driver_memory):
        phases = " ".join(f"{p}={r[f'{p}_s']}" for p in PHASES if r[f"{p}_s"] >= 0.05)
        print(f"epoch {r['epoch']}: latency={r['latency_s']} engine={r['engine_s']} "
              f"overhead={r['runner_overhead_s']} (feed count {r['feed_prepare_count_s']}) | {phases} | rows "
              + " ".join(f"{f}={r[f'rows_{f}']}" for f in FAMILIES))
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
