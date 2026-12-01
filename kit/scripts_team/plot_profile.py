"""Plot a finished (or partial) sweep from run_sweep.py.

    python scripts_team/plot_profile.py runs/sweep/s1
    python scripts_team/plot_profile.py runs/sweep/s1 --buckets 16 --memory 4g   # baseline for fig 1

Writes into <sweep>/figures/ (PDF + PNG) and a CSV with the numbers behind each figure:
  1. phase_breakdown   time per epoch split by phase, incremental vs batch (one config)
  2. spill_gc          memory spill and GC time per epoch, per driver memory
  3. latency_sweep     latency per epoch against num_buckets, per driver memory,
                       with batch re-extraction as dashed reference lines
  plus overhead.csv    profiled vs unprofiled latency of the same configuration
Times are means over the repeats; "outside Spark jobs" is the measured epoch time minus
the time covered by Spark jobs (driver Python, scheduling, streaming trigger).
Note that Spark is lazy: reading the before/after slices happens inside the
"agg: summarize slices" jobs, not in "state: lookup & slices".
"""
from __future__ import annotations

import argparse
import csv
import json
import statistics as st
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

GROUPS = ["runner / streaming", "state: lookup & slices", "state: rewrite buckets",
          "agg: summarize slices", "state: cleanup", "batch extraction", "outside Spark jobs"]
COLORS = dict(zip(GROUPS, ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17",
                           "#c9c9c9"]))
TEXT2, GRID = "#666666", "#e6e6e6"


def group_of(phase: str) -> str:
    if "write." in phase:
        return "state: rewrite buckets"
    if "summarize." in phase:
        return "agg: summarize slices"
    if "state.cleanup" in phase:
        return "state: cleanup"
    if "state.apply_batch" in phase:
        return "state: lookup & slices"
    if phase.startswith("batch"):
        return "batch extraction"
    return "runner / streaming"          # runner.* and (unlabeled) streaming-source jobs


def load(sweep: Path) -> list[dict]:
    runs = []
    for d in sorted(p for p in sweep.iterdir() if (p / "params.json").exists()):
        params = json.loads((d / "params.json").read_text())
        status = json.loads((d / "status.json").read_text()) if (d / "status.json").exists() else {}
        if status.get("status") != "done":
            continue
        times = {}
        if params["kind"] == "batch":
            b = json.loads((d / "batch.json").read_text())
            times = {int(k): v["mean_s"] for k, v in b.items()}
        else:
            ri = json.loads((d / "out" / "run_info.json").read_text())
            times = {int(k): v["latency_s"] for k, v in ri.items()}
        phases = []
        if (d / "phase_summary.csv").exists():
            with (d / "phase_summary.csv").open() as fh:
                phases = list(csv.DictReader(fh))
        runs.append({**params, "dir": d, "times": times, "phases": phases})
    return runs


def key(r: dict) -> tuple:
    return (r["kind"], r["dataset"], r["source"], r["driver_memory"], r["num_buckets"],
            r["shuffle_partitions"], r["profile"])


def mean_sd(xs):
    xs = [x for x in xs if x is not None]
    if not xs:
        return None, None
    return st.mean(xs), (st.stdev(xs) if len(xs) > 1 else 0.0)


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.grid(axis="y", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    ax.tick_params(colors=TEXT2, labelcolor="#191919")


def save(fig, out: Path, name: str):
    out.mkdir(exist_ok=True)
    fig.tight_layout()
    fig.savefig(out / f"{name}.pdf")
    fig.savefig(out / f"{name}.png", dpi=180)
    plt.close(fig)


def breakdown(runs, sel) -> dict:
    """{(kind, epoch): {group: mean seconds}} for the selected configuration."""
    by = defaultdict(lambda: defaultdict(list))
    for r in runs:
        if not r["profile"] or r["driver_memory"] != sel["memory"] \
                or r["shuffle_partitions"] != sel["shuffle"] or r["dataset"] != sel["dataset"]:
            continue
        if r["kind"] == "incremental" and (r["num_buckets"] != sel["buckets"]
                                           or r["source"] != sel["source"]):
            continue
        per_epoch = defaultdict(lambda: defaultdict(float))
        for p in r["phases"]:
            if p["epoch"] == "":
                continue
            per_epoch[int(p["epoch"])][group_of(p["phase"])] += float(p["job_wall_s"] or 0)
        for e, total in r["times"].items():
            g = per_epoch[e]
            g["outside Spark jobs"] = max(0.0, total - sum(g.values()))
            for name in GROUPS:
                by[(r["kind"], e)][name].append(g.get(name, 0.0))
    return {k: {g: st.mean(v) for g, v in d.items()} for k, d in by.items()}


def fig_breakdown(runs, sel, out: Path):
    data = breakdown(runs, sel)
    if not data:
        print("phase_breakdown: no runs match the baseline selection")
        return
    epochs = sorted({e for _, e in data})
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    width = 0.38
    for i, e in enumerate(epochs):
        for j, kind in enumerate(("incremental", "batch")):
            d = data.get((kind, e))
            if not d:
                continue
            x, bottom = i + (j - 0.5) * (width + 0.03), 0.0
            for g in GROUPS:
                v = d.get(g, 0.0)
                if v > 0:
                    ax.bar(x, v, width, bottom=bottom, color=COLORS[g], edgecolor="white", lw=0.8,
                           label=g if (i == 0) else None)
                    bottom += v
            ax.text(x, bottom + 0.3, f"{kind[:3]}.\n{bottom:.1f}s", ha="center", va="bottom", fontsize=7)
    ax.set_xticks(range(len(epochs)))
    ax.set_xticklabels([f"Epoch {e}" for e in epochs])
    ax.set_ylim(0, ax.get_ylim()[1] * 1.15)
    ax.set_ylabel("Time per epoch (s)")
    ax.set_title(f"Where the time goes: {sel['dataset']}, {sel['memory']}, {sel['buckets']} buckets, "
                 f"{sel['shuffle']} shuffle partitions", fontsize=9)
    h, l = ax.get_legend_handles_labels()
    uniq = dict(zip(l, h))
    ax.legend([uniq[g] for g in GROUPS if g in uniq], [g for g in GROUPS if g in uniq],
              frameon=False, fontsize=7, loc="upper left", bbox_to_anchor=(1.0, 1.0))
    style(ax)
    save(fig, out, "phase_breakdown")
    with (out / "phase_breakdown.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["kind", "epoch", *GROUPS])
        for (kind, e), d in sorted(data.items()):
            w.writerow([kind, e, *[round(d.get(g, 0.0), 3) for g in GROUPS]])


def fig_spill_gc(runs, out: Path):
    agg = defaultdict(lambda: defaultdict(lambda: {"spill": [], "gc": []}))
    for r in runs:
        if not r["profile"] or (r["kind"] == "incremental" and r["num_buckets"] != min(
                x["num_buckets"] for x in runs if x["kind"] == "incremental")):
            continue
        tot = defaultdict(lambda: [0.0, 0.0])
        for p in r["phases"]:
            if p["epoch"] != "":
                t = tot[int(p["epoch"])]
                t[0] += float(p["spill_mem_mb"] or 0) + float(p["spill_disk_mb"] or 0)
                t[1] += float(p["gc_s"] or 0)
        for e, (sp, gc) in tot.items():
            agg[(r["kind"], r["driver_memory"])][e]["spill"].append(sp)
            agg[(r["kind"], r["driver_memory"])][e]["gc"].append(gc)
    if not agg:
        return
    series = sorted(agg)
    epochs = sorted({e for s in series for e in agg[s]})
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.2))
    width = 0.8 / len(series)
    palette = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]
    rows = []
    for ax, metric, label in zip(axes, ("spill", "gc"), ("Spilled (MB, memory + disk)", "GC time (s)")):
        for k, s in enumerate(series):
            vals = [st.mean(agg[s][e][metric]) if agg[s][e][metric] else 0 for e in epochs]
            ax.bar([i + (k - (len(series) - 1) / 2) * width for i in range(len(epochs))], vals,
                   width * 0.92, color=palette[k % len(palette)], label=f"{s[0]}, {s[1]}")
            rows += [[metric, s[0], s[1], e, round(v, 3)] for e, v in zip(epochs, vals)]
        ax.set_xticks(range(len(epochs)))
        ax.set_xticklabels([f"Epoch {e}" for e in epochs])
        ax.set_ylabel(label)
        style(ax)
    axes[1].legend(frameon=False, fontsize=7)
    save(fig, out, "spill_gc")
    with (out / "spill_gc.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["metric", "kind", "driver_memory", "epoch", "mean"])
        w.writerows(rows)


def fig_sweep(runs, out: Path):
    inc = defaultdict(lambda: defaultdict(list))      # (mem, source) -> (buckets, epoch) -> times
    bat = defaultdict(lambda: defaultdict(list))      # mem -> epoch -> times
    for r in runs:
        if not r["profile"]:
            continue
        for e, t in r["times"].items():
            if r["kind"] == "incremental":
                inc[(r["driver_memory"], r["source"])][(r["num_buckets"], e)].append(t)
            else:
                bat[r["driver_memory"]][e].append(t)
    if not inc:
        return
    epochs = sorted({e for d in inc.values() for (_, e) in d})
    fig, axes = plt.subplots(1, len(epochs), figsize=(3.3 * len(epochs), 3.2), sharey=True, squeeze=False)
    palette = ["#257de0", "#f47230", "#00b894", "#f2a600"]
    rows = []
    for ax, e in zip(axes[0], epochs):
        for k, (cfg, d) in enumerate(sorted(inc.items())):
            bs = sorted({b for (b, ee) in d if ee == e})
            ms = [mean_sd(d[(b, e)]) for b in bs]
            ax.errorbar(bs, [m for m, _ in ms], yerr=[s for _, s in ms], marker="o", ms=4, lw=1.5,
                        capsize=2, color=palette[k % 4], label=f"incremental, {cfg[0]}, {cfg[1]}")
            rows += [["incremental", cfg[0], cfg[1], b, e, round(m, 3), round(s, 3)]
                     for b, (m, s) in zip(bs, ms)]
            if cfg[0] in bat and bat[cfg[0]][e]:
                m, s = mean_sd(bat[cfg[0]][e])
                ax.axhline(m, ls="--", lw=1, color=palette[k % 4], alpha=0.7)
                rows.append(["batch", cfg[0], "snapshot", "", e, round(m, 3), round(s, 3)])
        all_b = sorted({b for d in inc.values() for (b, _) in d})
        ax.set_xscale("log", base=2)
        ax.set_xticks(all_b)
        ax.set_xticklabels([str(b) for b in all_b])
        ax.minorticks_off()
        ax.set_xlabel("num_buckets")
        ax.set_title(f"Epoch {e}", fontsize=9)
        style(ax)
    axes[0][0].set_ylabel("Latency (s)  [dashed: batch]")
    axes[0][-1].legend(frameon=False, fontsize=7)
    save(fig, out, "latency_sweep")
    with (out / "latency_sweep.csv").open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["kind", "driver_memory", "source", "num_buckets", "epoch", "mean_s", "sd_s"])
        w.writerows(rows)


def overhead(runs, out: Path):
    by = defaultdict(lambda: defaultdict(list))
    for r in runs:
        base = key(r)[:-1]
        for e, t in r["times"].items():
            by[(base, e)][r["profile"]].append(t)
    rows = []
    for (base, e), d in sorted(by.items(), key=str):
        if True in d and False in d:
            p, n = st.mean(d[True]), st.mean(d[False])
            rows.append([base[0], base[3], base[4], e, round(n, 3), round(p, 3), round(100 * (p - n) / n, 1)])
    if rows:
        out.mkdir(exist_ok=True)
        with (out / "overhead.csv").open("w", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["kind", "driver_memory", "num_buckets", "epoch", "unprofiled_s", "profiled_s", "overhead_pct"])
            w.writerows(rows)
        for r in rows:
            print(f"overhead {r[0]:<11} {r[1]:>4} b={r[2]} epoch {r[3]}: {r[4]}s -> {r[5]}s ({r[6]:+}%)")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("sweep")
    ap.add_argument("--dataset", default="dblp")
    ap.add_argument("--source", default="file")
    ap.add_argument("--buckets", type=int, default=16)
    ap.add_argument("--memory", default="4g")
    ap.add_argument("--shuffle", type=int, default=8)
    a = ap.parse_args()
    sweep = Path(a.sweep)
    runs = load(sweep)
    print(f"{len(runs)} finished runs in {sweep}")
    out = sweep / "figures"
    sel = dict(dataset=a.dataset, source=a.source, buckets=a.buckets, memory=a.memory, shuffle=a.shuffle)
    fig_breakdown(runs, sel, out)
    fig_spill_gc(runs, out)
    fig_sweep(runs, out)
    overhead(runs, out)
    print(f"figures in {out}")


if __name__ == "__main__":
    main()
