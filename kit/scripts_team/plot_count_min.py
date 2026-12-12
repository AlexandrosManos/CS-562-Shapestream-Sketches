"""Figures for the Count-Min accuracy results (results/count_min/*.csv)."""
from __future__ import annotations
import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, NullFormatter


KIT_DIR = Path(__file__).resolve().parents[1]
SERIES = ("#257de0", "#f47230", "#00b894")
MARKERS = ("o", "s", "^")
INK, INK_2, GRID = "#191919", "#666666", "#e6e6e6"


def load(path: Path) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k, v in r.items():
            try:
                r[k] = float(v)
            except ValueError:
                pass
    return rows


def pick(rows, **match):
    return [r for r in rows if all(r[k] == v for k, v in match.items())]


def style(ax, title):
    ax.set_title(title, fontsize=9, color=INK, loc="left")
    ax.grid(True, which="major", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(INK_2)
    ax.tick_params(colors=INK_2, labelsize=7.5)


def end_label(ax, x, y, text, color, dy=0):
    ax.annotate(text, (x, y), xytext=(5, dy), textcoords="offset points",
                va="center", fontsize=7.5, color=INK)
    ax.plot([], [], color=color)


def width_axis(ax, rows):
    widths = sorted({r["width"] for r in rows})
    kb = {r["width"]: r["state_kb"] for r in rows}
    ax.set_xscale("log", base=2)
    ax.set_xticks(widths)
    ax.set_xticklabels([f"$2^{{{int(w).bit_length() - 1}}}$\n{kb[w]:.0f} KB" for w in widths])
    ax.set_xlim(widths[0] / 1.4, widths[-1] * 3.2)
    ax.minorticks_off()
    return widths


def line(ax, xs, ys, i, label, hollow=False, dashed=False):
    ax.plot(xs, ys, color=SERIES[i] if i is not None else INK_2, linewidth=2 if not dashed else 1.2,
            linestyle="--" if dashed else "-", marker=None if dashed else MARKERS[i], markersize=6,
            markerfacecolor="white" if hollow else (SERIES[i] if i is not None else INK_2),
            markeredgecolor="white" if not hollow else SERIES[i], markeredgewidth=1.2 if not hollow else 1.6,
            label=label, zorder=3)


def figure_width(dblp, toy, epoch, out: Path):
    rows = pick(dblp, family="value", epoch=epoch)
    toy_rows = pick(toy, family="value", epoch=epoch)
    fig, (a, b) = plt.subplots(1, 2, figsize=(7.2, 2.9))

    widths = width_axis(a, rows)
    for i, (col, name, dy) in enumerate((("mean_abs_err", "mean error", -4), ("p99_err", "p99 error", 5))):
        ys = [r[col] for r in rows]
        line(a, widths, ys, i, name)
        end_label(a, widths[-1], ys[-1], name, SERIES[i], dy)
    bound = [r["bound"] for r in rows]
    line(a, widths, bound, None, "bound", dashed=True)
    end_label(a, widths[-1], bound[-1], "$e/w \\cdot N$ bound", INK_2)
    a.set_yscale("log")
    a.set_ylabel("absolute error (count)", fontsize=8, color=INK)
    style(a, f"(a) Value frequency error, DBLP epoch {int(epoch)}")

    width_axis(b, rows)
    series = (
        ([r["top100_rel_err"] * 100 for r in rows], "DBLP top-100"),
        ([r["top1000_rel_err"] * 100 for r in rows], "DBLP top-1000"),
        ([r["top100_rel_err"] * 100 for r in toy_rows], "toy top-100\n(exact at $2^{14}$)"),
    )
    for i, (ys, name) in enumerate(series):
        xs = [w for w, y in zip(widths, ys) if y > 0]
        ys = [y for y in ys if y > 0]
        line(b, xs, ys, i, name)
        end_label(b, xs[-1], ys[-1], name, SERIES[i])
    b.set_yscale("log")
    b.set_ylabel("relative error (%)", fontsize=8, color=INK)
    style(b, "(b) Error on the most frequent values")

    fig.supxlabel("Count-Min width (depth 4) and size", fontsize=8, color=INK)
    fig.tight_layout()
    save(fig, out)


def figure_deletions(dblp, deletions, out: Path):
    rows = pick(dblp, family="value")
    epochs = sorted({int(r["epoch"]) for r in rows})
    widths = sorted({r["width"] for r in rows})
    fig, ax = plt.subplots(figsize=(4.2, 2.9))
    for i, w in enumerate(widths):
        per = sorted(pick(rows, width=w), key=lambda r: r["epoch"])
        ys = [r["mean_abs_err"] for r in per]
        name = f"$w=2^{{{int(w).bit_length() - 1}}}$"
        line(ax, epochs, ys, i, name)
        touched = [(int(r["epoch"]), r["deleted_touched_mean_abs_err"]) for r in per if r["deleted_touched_mean_abs_err"] != ""]
        if touched:
            ax.plot(*zip(*touched), linestyle="none", marker=MARKERS[i], markersize=10,
                    markerfacecolor="none", markeredgecolor=SERIES[i], markeredgewidth=1.2, zorder=4)
        end_label(ax, epochs[-1], ys[-1], name, SERIES[i])
    ax.plot([], [], linestyle="none", marker="o", markersize=8, markerfacecolor="none",
            markeredgecolor=INK_2, label="keys touched by deletions")
    ax.legend(handles=[ax.lines[-1]], loc="center left", fontsize=7.5, frameon=False, bbox_to_anchor=(0.0, 0.27))
    ax.set_yscale("log")
    ax.set_yticks([200, 500, 1000, 2000, 4000])
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.yaxis.set_minor_formatter(NullFormatter())
    ax.set_xticks(epochs)
    ax.set_xticklabels([f"epoch {e}\n{deletions.get(e, 0) / 1000:.1f}k deletions" for e in epochs])
    ax.set_xlim(epochs[0] - 0.3, epochs[-1] + 0.6)
    ax.set_ylabel("mean absolute error (count)", fontsize=8, color=INK)
    style(ax, "Value frequency error as deletions accumulate (DBLP)")
    fig.tight_layout()
    save(fig, out)


def save(fig, out: Path):
    out.parent.mkdir(parents=True, exist_ok=True)
    for ext in (".pdf", ".png"):
        fig.savefig(out.with_suffix(ext), dpi=200, bbox_inches="tight")
    plt.close(fig)
    print(f"wrote {out.with_suffix('.pdf')} and .png")


def cumulative_deletions(manifest: Path) -> dict[int, int]:
    if not manifest.exists():
        return {}
    total, out = 0, {}
    for e in json.loads(manifest.read_text())["epochs"]:
        total += e["deletions"]
        out[e["epoch"]] = total
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dblp", default=str(KIT_DIR / "results/count_min/dblp_accuracy.csv"))
    ap.add_argument("--toy", default=str(KIT_DIR / "results/count_min/toy_accuracy.csv"))
    ap.add_argument("--manifest", default=str(KIT_DIR / "data/dblp/streams/full/manifest.json"))
    ap.add_argument("--epoch", type=int, default=2)
    ap.add_argument("--out-dir", default=str(KIT_DIR / "results/figures"))
    a = ap.parse_args(argv)
    dblp, toy = load(Path(a.dblp)), load(Path(a.toy))
    out = Path(a.out_dir)
    figure_width(dblp, toy, float(a.epoch), out / "count_min_width")
    figure_deletions(dblp, cumulative_deletions(Path(a.manifest)), out / "count_min_deletions")


if __name__ == "__main__":
    main()
