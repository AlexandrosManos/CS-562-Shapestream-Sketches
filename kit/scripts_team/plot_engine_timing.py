"""Figure: where the sketch engine spends each epoch, before and after a change (results/timing/*.csv)."""
from __future__ import annotations
import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402


KIT_DIR = Path(__file__).resolve().parents[1]
INK, INK_2, GRID = "#191919", "#666666", "#e6e6e6"
PHASES = (
    ("Graph update (apply_batch)", ("apply_batch_s",), "#257de0"),
    ("Delta inputs (persist)", ("deltas_enter_s",), "#f47230"),
    ("Delta query (Spark to driver)", ("iter_wait_s",), "#00b894"),
    ("Driver sketch updates", ("apply_value_s", "apply_multiplicity_s", "apply_membership_s", "loop_other_s"), "#f2a600"),
    ("s1 dirty-group rebuild", ("on_epoch_end_s",), "#ee7fac"),
    ("Stats, feed, other", ("current_stats_s", "runner_overhead_s", "deltas_exit_s", "cleanup_s"), "#008a17"),
)


def load(path: Path) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return [{k: (float(v) if v.replace(".", "", 1).replace("-", "", 1).isdigit() else v) for k, v in r.items()}
                for r in csv.DictReader(f)]


def bars(ax, rows, labels):
    y = list(range(len(rows)))[::-1]
    left = [0.0] * len(rows)
    for name, cols, color in PHASES:
        widths = [sum(r.get(c, 0) or 0 for c in cols) for r in rows]
        ax.barh(y, widths, left=left, height=0.55, color=color, edgecolor="white", linewidth=1.5, label=name)
        left = [a + b for a, b in zip(left, widths)]
    for yi, r in zip(y, rows):
        ax.annotate(f"{r['latency_s']:.0f} s", (r["latency_s"], yi), xytext=(4, 0), textcoords="offset points",
                    va="center", fontsize=7.5, color=INK)
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=8, color=INK)
    ax.set_xlim(0, max(r["latency_s"] for r in rows) * 1.15)
    ax.set_xlabel("seconds", fontsize=8, color=INK)
    ax.grid(True, axis="x", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(INK_2)
    ax.tick_params(axis="x", colors=INK_2, labelsize=7.5)
    ax.tick_params(axis="y", length=0)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    timing = KIT_DIR / "results/timing"
    ap.add_argument("--before", nargs=2, default=[str(timing / "dblp_s1_main.csv"), str(timing / "dblp_s2_main.csv")],
                    help="s1 and s2 timings before the change")
    ap.add_argument("--after", nargs=2, default=[str(timing / "dblp_s1.csv"), str(timing / "dblp_s2.csv")],
                    help="s1 and s2 timings after the change")
    ap.add_argument("--out", default=str(KIT_DIR / "results/figures/engine_timing"))
    a = ap.parse_args(argv)
    runs = [(f"{s} {tag}", load(Path(path)))
            for s, before, after in zip(("s1", "s2"), a.before, a.after)
            for tag, path in (("before", before), ("after", after))]

    fig, (top, bottom) = plt.subplots(2, 1, figsize=(7.2, 4.8), gridspec_kw={"height_ratios": [4, 8]})
    first = [(name, r) for name, rows in runs for r in rows if r["epoch"] == 0]
    bars(top, [r for _, r in first], [name for name, _ in first])
    top.set_title("(a) Epoch 0: bulk load of 2.96M events", fontsize=9, color=INK, loc="left")
    later = [(name, r) for name, rows in runs for r in rows if r["epoch"] > 0]
    later.sort(key=lambda item: (item[1]["epoch"], item[0][:2]))
    bars(bottom, [r for _, r in later], [f"{name}, epoch {int(r['epoch'])}" for name, r in later])
    bottom.set_title("(b) Epochs 1 and 2: 67k and 36k events", fontsize=9, color=INK, loc="left")
    handles, names = top.get_legend_handles_labels()
    fig.legend(handles, names, loc="lower center", ncol=3, fontsize=7.5, frameon=False, bbox_to_anchor=(0.5, -0.07))
    fig.suptitle("Sketch engine time per epoch, DBLP (p=12, w=4096, 4g driver): before and after Spark-side aggregation",
                 fontsize=9, color=INK, x=0.01, ha="left")
    fig.tight_layout()
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    for ext in (".pdf", ".png"):
        fig.savefig(out.with_suffix(ext), dpi=200, bbox_inches="tight")
    print(f"wrote {out.with_suffix('.pdf')} and .png")


if __name__ == "__main__":
    main()
