"""Count-Min accuracy per width: value frequencies, multiplicities and maxCount against exact counts."""
from __future__ import annotations
import argparse
import csv
import math
import shutil
import sys
import tempfile
import time
from pathlib import Path


KIT_DIR = Path(__file__).resolve().parents[1]
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

from engine.count_min import CountMinSketch, MultiplicitySketch  # noqa: E402
from engine.sketch_engine import SketchEngine  # noqa: E402
from engine.streaming_runner import TEAM, StreamingRunner, dataset_name, fresh_state_dir  # noqa: E402
from shapestream.spark_io import get_spark  # noqa: E402


WIDTHS = (1024, 4096, 16384)
DEPTH = 4
FIELDS = (
    "dataset", "epoch", "family", "width", "depth", "state_kb",
    "keys_live", "keys_deleted", "mass", "bound", "delta",
    "mean_abs_err", "mean_rel_err", "exact_frac", "top100_rel_err", "top1000_rel_err", "top1000_min_count", "p99_err", "max_err", "over_bound_frac",
    "deleted_touched_mean_abs_err", "untouched_mean_abs_err",
    "phantom_frac", "phantom_mean", "matches_rebuild",
    "maxcount_groups", "maxcount_exact_frac", "maxcount_over", "maxcount_under",
)


def _key(values) -> tuple:
    return tuple(sys.intern(v) if isinstance(v, str) else v for v in values)


class TrackedSketchEngine(SketchEngine):
    """SketchEngine that also feeds every value and multiplicity delta to exact counters and to one sketch per width."""

    value_cells = False  # one row per value key, not pre-aggregated Count-Min cells

    def __init__(self, spark, widths=WIDTHS, depth=DEPTH, dataset="", check_rebuild=True, **params):
        super().__init__(spark, cm_width=widths[0], cm_depth=depth, **params)
        self.widths, self.depth, self.dataset, self.check_rebuild = widths, depth, dataset, check_rebuild
        self.value_sketches = {w: CountMinSketch(w, depth) for w in widths}
        self.multiplicity_sketches = {w: MultiplicitySketch(w, depth) for w in widths}
        self.exact = {"value": {}, "multiplicity": {}}
        self.deleted = {"value": set(), "multiplicity": set()}
        self.rows = []

    def _apply_delta(self, row) -> None:
        super()._apply_delta(row)
        if row.family not in self.exact:
            return
        key = _key(row.key)
        if row.family == "multiplicity":
            key = (key[0], key[1], int(key[2]))
        delta = row.added - row.removed
        for w in self.widths:
            if row.family == "value":
                self.value_sketches[w].update(key, delta)
            else:
                self.multiplicity_sketches[w].update(*key, delta)
        exact = self.exact[row.family]
        exact[key] = exact.get(key, 0) + delta
        if row.removed:
            self.deleted[row.family].add(key)

    def on_epoch_end(self, epoch: int) -> None:
        super().on_epoch_end(epoch)
        start = time.perf_counter()
        for w in self.widths:
            self.multiplicity_sketches[w].retain(self.hll.keys())
            self.rows.append(self._measure(epoch, "value", w, self.value_sketches[w]))
            sketch = self.multiplicity_sketches[w]
            row = self._measure(epoch, "multiplicity", w, sketch.cms, sketch.metadata_bytes())
            row.update(self._max_counts(self.multiplicity_sketches[w]))
            self.rows.append(row)
        print(f"epoch {epoch}: measured {len(self.widths)} widths in {time.perf_counter() - start:.1f}s", flush=True)

    def _measure(self, epoch: int, family: str, width: int, cms: CountMinSketch, extra_bytes: int = 0) -> dict:
        exact, deleted = self.exact[family], self.deleted[family]
        mass = sum(exact.values())
        if cms.total() != mass:
            raise AssertionError(f"{family} w={width}: sketch total {cms.total()} != exact mass {mass}")
        _, delta, bound = cms.error_bound()

        live, touched, untouched, phantoms, gone = [], [], [], [], 0
        for key, count in exact.items():
            err = cms.estimate(key) - count
            if err < 0:
                raise AssertionError(f"{family} w={width}: underestimate for {key}")
            if count:
                live.append((err, count))
                (touched if key in deleted else untouched).append(err)
            else:
                gone += 1
                if err:
                    phantoms.append(err)
        errs = sorted(err for err, _ in live)
        top = sorted(live, key=lambda item: -item[1])[:1000]
        row = {
            "dataset": self.dataset, "epoch": epoch, "family": family, "width": width, "depth": self.depth,
            "state_kb": round((cms.state_bytes() + extra_bytes) / 1024, 1),
            "keys_live": len(live), "keys_deleted": gone, "mass": mass,
            "bound": round(bound, 2), "delta": round(delta, 4),
            "mean_abs_err": _mean(errs),
            "mean_rel_err": _mean([err / count for err, count in live]),
            "exact_frac": _mean([err == 0 for err in errs]),
            "top100_rel_err": _mean([err / count for err, count in top[:100]]),
            "top1000_rel_err": _mean([err / count for err, count in top]),
            "top1000_min_count": top[-1][1] if top else 0,
            "p99_err": errs[min(len(errs) - 1, int(0.99 * len(errs)))] if errs else 0,
            "max_err": errs[-1] if errs else 0,
            "over_bound_frac": _mean([err > bound for err in errs]),
            "deleted_touched_mean_abs_err": _mean(touched) if touched else "",
            "untouched_mean_abs_err": _mean(untouched) if untouched else "",
            "phantom_frac": round(len(phantoms) / gone, 4) if gone else "",
            "phantom_mean": _mean(phantoms) if phantoms else 0,
            "matches_rebuild": self._matches_rebuild(family, width, cms) if self.check_rebuild else "",
        }
        return row

    def _matches_rebuild(self, family: str, width: int, cms: CountMinSketch) -> bool:
        # A sketch built from the current counts only; equal counters mean deletions left no residue.
        rebuilt = CountMinSketch(width, self.depth)
        for key, count in self.exact[family].items():
            if count:
                rebuilt.update(key, count)
        return rebuilt._counts == cms._counts

    def _max_counts(self, sketch: MultiplicitySketch) -> dict:
        true_max = {}
        for (cls, p, k), count in self.exact["multiplicity"].items():
            if count:
                true_max[cls, p] = max(true_max.get((cls, p), 0), k)
        over = under = 0
        for (cls, p), k in true_max.items():
            estimate = sketch.max_count(cls, p)
            over += estimate > k
            under += estimate < k
        groups = len(true_max)
        return {
            "maxcount_groups": groups,
            "maxcount_exact_frac": round(1 - (over + under) / groups, 4) if groups else "",
            "maxcount_over": over, "maxcount_under": under,
        }


def _mean(values) -> float:
    values = list(values)
    return round(sum(values) / len(values), 4) if values else 0


def run(stream: str, out_csv: str, widths=WIDTHS, depth: int = DEPTH, hll_p: int = 12,
        deletions: str = "s1", driver_memory: str | None = None, check_rebuild: bool = True) -> list[dict]:
    dataset = dataset_name(stream)
    work = tempfile.mkdtemp(prefix="cm_accuracy_")
    try:
        spark = get_spark(f"count_min_accuracy-{dataset}", driver_memory)
        engine = TrackedSketchEngine(spark, widths, depth, dataset, check_rebuild,
                                     state_dir=fresh_state_dir(work), hll_p=hll_p, deletions=deletions)
        runner = StreamingRunner(spark, engine, work, {"team": TEAM, "variant": "cm-accuracy", "dataset": dataset})
        runner.run_files(stream)
    finally:
        shutil.rmtree(work, ignore_errors=True)

    Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(engine.rows)
    return engine.rows


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stream", required=True, help="stream folder, e.g. data/dblp/streams/full")
    ap.add_argument("--out", required=True, help="CSV to write")
    ap.add_argument("--widths", type=int, nargs="+", default=list(WIDTHS))
    ap.add_argument("--depth", type=int, default=DEPTH)
    ap.add_argument("--hll-p", type=int, default=12)
    ap.add_argument("--deletions", default="s1")
    ap.add_argument("--driver-memory")
    ap.add_argument("--no-rebuild-check", action="store_true")
    a = ap.parse_args(argv)
    rows = run(a.stream, a.out, tuple(a.widths), a.depth, a.hll_p, a.deletions, a.driver_memory,
               not a.no_rebuild_check)
    for r in rows:
        print(f"epoch {r['epoch']} {r['family']:<12} w={r['width']:<6} live={r['keys_live']:<8} "
              f"mean_err={r['mean_abs_err']:<8} rel={r['mean_rel_err']:<8} top100={r['top100_rel_err']:<7} exact={r['exact_frac']:<7} "
              f"bound={r['bound']:<9} over={r['over_bound_frac']:<7} rebuild={r['matches_rebuild']} "
              f"maxcount={r.get('maxcount_exact_frac', '')}")
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
