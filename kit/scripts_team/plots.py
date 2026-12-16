"""Summarize experiment replicates and generate the report figures."""
from __future__ import annotations

import argparse
import csv
import json
import re
import statistics
from collections import defaultdict
from pathlib import Path


KIT_DIR = Path(__file__).resolve().parents[1]
RUN_SUFFIX = re.compile(r"-run(\d+)$")
# Fixed series styles: colour follows the series, and each also has its own marker.
SERIES_STYLE = {
    "exact": {"color": "#257de0", "marker": "o"},
    "A1 s1": {"color": "#f47230", "marker": "s"},
    "A1 s2": {"color": "#00b894", "marker": "^"},
    "batch re-extraction": {"color": "#f2a600", "marker": "D"},
}
P_MARKERS = {"10": "o", "12": "s", "14": "^"}
METRIC_FIELDS = (
    "gold_constraints",
    "pred_constraints",
    "precision",
    "recall",
    "f1",
    "support_mape",
    "class_count_mape",
    "cardinality_accuracy",
    "latency_s",
    "events_per_s",
    "state_mb",
    "purity",
    "ari",
)


def _rows(path: str | Path) -> list[dict]:
    """Read a results CSV into a list of dictionaries."""
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _float(row: dict, key: str):
    """Return an optional numeric CSV field as a float."""
    value = row.get(key)
    if value in (None, ""):
        return None
    return float(value)


def _variant_and_run(variant: str) -> tuple[str, int | None]:
    """Split the run identifier appended by the experiment runner."""
    match = RUN_SUFFIX.search(variant)
    if match is None:
        return variant, None
    return variant[: match.start()], int(match.group(1))


def summarize_rows(
    rows: list[dict], expected_runs: int = 3
) -> list[dict]:
    """Compute per-configuration means and sample standard deviations."""
    if expected_runs < 1:
        raise ValueError("expected_runs must be at least one")
    groups = defaultdict(list)
    for row in rows:
        variant, _ = _variant_and_run(row.get("variant", "unknown"))
        key = (
            row.get("team", ""),
            row.get("dataset", ""),
            variant,
            row.get("epoch", ""),
            row.get("sigma", ""),
            row.get("tau", ""),
        )
        groups[key].append(row)

    summary = []
    for key, samples in sorted(groups.items(), key=lambda item: tuple(map(str, item[0]))):
        if len(samples) != expected_runs:
            raise ValueError(
                f"Expected {expected_runs} runs for dataset={key[1]}, "
                f"variant={key[2]}, epoch={key[3]}, sigma={key[4]}, tau={key[5]}; "
                f"found {len(samples)}"
            )
        item = dict(zip(("team", "dataset", "variant", "epoch", "sigma", "tau"), key))
        item["runs"] = len(samples)
        for field in METRIC_FIELDS:
            values = [
                value for row in samples
                if (value := _float(row, field)) is not None
            ]
            if values:
                item[f"{field}_mean"] = statistics.mean(values)
                item[f"{field}_std"] = (
                    statistics.stdev(values) if len(values) > 1 else 0.0
                )
            else:
                item[f"{field}_mean"] = ""
                item[f"{field}_std"] = ""
        summary.append(item)
    return summary


def write_summary(rows: list[dict], output_path: str | Path) -> list[dict]:
    """Write the three-run summary CSV and return its rows."""
    summary = summarize_rows(rows)
    fields = [
        "team", "dataset", "variant", "epoch", "sigma", "tau", "runs",
        *(
            name
            for metric in METRIC_FIELDS
            for name in (f"{metric}_mean", f"{metric}_std")
        ),
    ]
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(summary)
    return summary


def _tradeoff_averages(rows: list[dict]) -> dict[int, dict[str, tuple[float, float]]]:
    """Return mean (state_mb, support_mape) per epoch and variant at sigma=10, tau=0.1."""
    samples = defaultdict(lambda: {"state": [], "mape": []})
    for row in rows:
        if _float(row, "sigma") != 10 or _float(row, "tau") != 0.1:
            continue
        state = _float(row, "state_mb")
        mape = _float(row, "support_mape")
        if state is None or mape is None:
            continue
        variant, _ = _variant_and_run(row.get("variant", "unknown"))
        sample = samples[(int(row["epoch"]), variant)]
        sample["state"].append(state)
        sample["mape"].append(mape)

    averages = defaultdict(dict)
    for (epoch, variant), sample in samples.items():
        averages[epoch][variant] = (
            statistics.mean(sample["state"]),
            statistics.mean(sample["mape"]),
        )
    return dict(averages)


def _deletion_growth_averages(rows: list[dict]) -> dict[tuple[str, str], dict[int, float]]:
    """Return mean support MAPE per dataset, strategy, and epoch."""
    samples = defaultdict(list)
    for row in rows:
        if _float(row, "sigma") != 10 or _float(row, "tau") != 0.1:
            continue
        variant, _ = _variant_and_run(row.get("variant", ""))
        parts = variant.split("-")
        if len(parts) < 4 or parts[0] != "A1" or not parts[1].startswith("s"):
            continue
        mape = _float(row, "support_mape")
        dataset = row.get("dataset")
        if mape is None or not dataset:
            continue
        samples[(dataset, parts[1], int(row["epoch"]))].append(mape)

    averages = defaultdict(dict)
    for (dataset, strategy, epoch), mapes in samples.items():
        averages[(dataset, strategy)][epoch] = statistics.mean(mapes)
    return dict(averages)


def _cumulative_deletions(manifest_path: Path) -> dict[int, int]:
    """Read per-epoch deletion totals and return cumulative totals by epoch."""
    with manifest_path.open(encoding="utf-8") as f:
        manifest = json.load(f)
    cumulative = 0
    totals = {}
    for epoch_info in sorted(manifest["epochs"], key=lambda item: int(item["epoch"])):
        epoch = int(epoch_info["epoch"])
        cumulative += int(epoch_info["deletions"])
        totals[epoch] = cumulative
    return totals


def deletion_growth_rows(
    rows: list[dict], data_root: str | Path = KIT_DIR / "data"
) -> list[dict]:
    """Quantify support-MAPE changes against cumulative deletions by epoch."""
    samples = defaultdict(list)
    manifests = {}
    for row in rows:
        if _float(row, "sigma") != 10 or _float(row, "tau") != 0.1:
            continue
        variant, _ = _variant_and_run(row.get("variant", ""))
        parts = variant.split("-")
        mape = _float(row, "support_mape")
        dataset = row.get("dataset")
        if (
            len(parts) < 4 or parts[0] != "A1" or not parts[1].startswith("s")
            or mape is None or not dataset
        ):
            continue
        samples[(dataset, parts[1], int(row["epoch"]))].append(mape)
        if dataset not in manifests:
            path = Path(data_root) / dataset / "streams" / "full" / "manifest.json"
            manifests[dataset] = _cumulative_deletions(path)

    means = {
        key: statistics.mean(values)
        for key, values in samples.items()
    }
    baseline = {
        (dataset, strategy): mean
        for (dataset, strategy, epoch), mean in means.items()
        if epoch == min(
            e for d, s, e in means if d == dataset and s == strategy
        )
    }
    output = []
    for (dataset, strategy, epoch), values in sorted(samples.items()):
        deletions = manifests[dataset]
        if epoch not in deletions:
            raise ValueError(
                f"Stream manifest has no deletion totals for {dataset} epoch {epoch}"
            )
        output.append({
            "dataset": dataset,
            "strategy": strategy,
            "epoch": epoch,
            "cumulative_deletions": deletions[epoch],
            "mean_support_mape": statistics.mean(values),
            "std_support_mape": (
                statistics.stdev(values) if len(values) > 1 else 0.0
            ),
            "config_run_samples": len(values),
            "change_from_first_epoch": (
                statistics.mean(values) - baseline[(dataset, strategy)]
            ),
        })
    return output


def write_deletion_growth(rows: list[dict], output_path: str | Path) -> list[dict]:
    """Write the deletion-error summary CSV."""
    growth = deletion_growth_rows(rows)
    fields = [
        "dataset", "strategy", "epoch", "cumulative_deletions",
        "mean_support_mape", "std_support_mape", "config_run_samples",
        "change_from_first_epoch",
    ]
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(growth)
    return growth


def _mean_std(values: list[float]) -> tuple[float, float]:
    return (
        statistics.mean(values),
        statistics.stdev(values) if len(values) > 1 else 0.0,
    )


def _latency_groups(rows: list[dict], dataset: str) -> dict[tuple[str, int], list[float]]:
    """Group per-run latency values by variant and epoch at sigma=10, tau=0.1."""
    groups = defaultdict(list)
    for row in rows:
        if (
            row.get("dataset") != dataset
            or _float(row, "sigma") != 10
            or _float(row, "tau") != 0.1
        ):
            continue
        latency = _float(row, "latency_s")
        if latency is None:
            continue
        variant, _ = _variant_and_run(row.get("variant", "unknown"))
        parts = variant.split("-")
        label = "exact" if variant == "exact" else (
            f"A1 {parts[1]}" if parts[0] == "A1" and len(parts) > 1 else variant
        )
        groups[(label, int(row["epoch"]))].append(latency)
    return dict(groups)


def _read_batch_latency(path: str | Path, dataset: str) -> dict[int, dict]:
    with open(path, encoding="utf-8") as f:
        content = json.load(f)
    recorded_dataset = content.get("dataset")
    if recorded_dataset and recorded_dataset != dataset:
        raise ValueError(
            f"Batch benchmark is for {recorded_dataset}, not requested dataset {dataset}"
        )
    epochs = content.get("epochs", content)
    return {int(epoch): values for epoch, values in epochs.items() if str(epoch).isdigit()}


def generate_plots(
    results_csv: str,
    output_dir: str,
    batch_latency: str,
    dataset: str = "dblp",
    timing_results_csv: str | None = None,
) -> list[Path]:
    """Write report figures, reading Kafka latency from its optional separate CSV."""
    rows = _rows(results_csv)
    if not rows:
        raise ValueError("Results CSV contains no rows")
    timing_rows = _rows(timing_results_csv) if timing_results_csv else rows
    if not timing_rows:
        raise ValueError("Timing results CSV contains no rows")
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    summary = write_summary(
        rows, Path(results_csv).with_name(Path(results_csv).stem + "_summary.csv")
    )
    write_deletion_growth(
        rows,
        Path(results_csv).with_name(Path(results_csv).stem + "_deletion_growth.csv"),
    )
    summary = [
        row for row in summary
        if row["dataset"] == dataset and row["sigma"] == "10" and row["tau"] == "0.1"
    ]
    raw_rows = [
        row for row in rows
        if row.get("dataset") == dataset
        and _float(row, "sigma") == 10
        and _float(row, "tau") == 0.1
    ]
    if not summary:
        raise ValueError(f"No {dataset} summary rows at sigma=10, tau=0.1")

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as exc:
        raise RuntimeError("matplotlib is required to generate plots") from exc

    f1_groups = defaultdict(list)
    for row in raw_rows:
        f1 = _float(row, "f1")
        if f1 is None:
            continue
        variant, _ = _variant_and_run(row.get("variant", "unknown"))
        parts = variant.split("-")
        label = "exact" if variant == "exact" else (
            f"A1 {parts[1]}" if parts[0] == "A1" and len(parts) > 1 else variant
        )
        f1_groups[(label, int(row["epoch"]))].append(f1)

    fig, ax = plt.subplots(figsize=(7.2, 4.5))
    for label in sorted({key[0] for key in f1_groups}):
        epochs = sorted(epoch for name, epoch in f1_groups if name == label)
        means, deviations = zip(*[
            _mean_std(f1_groups[(label, epoch)]) for epoch in epochs
        ])
        ax.errorbar(
            epochs, means, yerr=deviations, capsize=2, label=label.replace("A1 s", "S"),
            markersize=7, linewidth=2, **SERIES_STYLE.get(label, {"marker": "o"}),
        )
    ax.set(
        xlabel="Epoch",
        ylabel="F1 (axis starts at 0.98)",
        title=rf"{dataset}: F1 at $\sigma=10,\ \tau=0.1$ (mean of all grid configurations)",
        ylim=(0.98, 1.002),
        xticks=sorted({epoch for _, epoch in f1_groups}),
    )
    ax.grid(True, alpha=0.3)
    ax.legend(ncol=2, fontsize="small")
    fig.tight_layout()
    f1_path = out / "f1_per_epoch.png"
    fig.savefig(f1_path, dpi=300, bbox_inches="tight")
    plt.close(fig)

    tradeoff = defaultdict(list)
    for row in summary:
        state = _float(row, "state_mb_mean")
        mape = _float(row, "support_mape_mean")
        if state is not None and mape is not None:
            tradeoff[int(row["epoch"])].append(row)
    if not tradeoff:
        raise ValueError(f"No {dataset} state/MAPE measurements for the trade-off plot")
    epochs = sorted(tradeoff)
    fig, axes = plt.subplots(
        1, len(epochs), figsize=(5 * len(epochs), 4.2), squeeze=False, sharey=True
    )
    handles = {}
    for epoch, ax in zip(epochs, axes[0]):
        for row in tradeoff[epoch]:
            parts = row["variant"].split("-")
            if row["variant"] == "exact":
                style, label = SERIES_STYLE["exact"], "exact"
            elif parts[0] == "A1":
                p = parts[2][1:]
                style = {"color": SERIES_STYLE[f"A1 {parts[1]}"]["color"],
                         "marker": P_MARKERS.get(p, "o")}
                label = f"{parts[1].upper()}, p={p}"
            else:
                continue
            handle = ax.errorbar(
                [_float(row, "state_mb_mean")],
                [_float(row, "support_mape_mean")],
                xerr=[_float(row, "state_mb_std") or 0],
                yerr=[_float(row, "support_mape_std") or 0],
                linestyle="none", markersize=8, markeredgecolor="white",
                markeredgewidth=1, **style,
            )
            handles.setdefault(label, handle)
        ax.set(
            xlabel="State memory (MB)",
            title=f"Epoch {epoch}",
        )
        ax.grid(True, alpha=0.3)
    axes[0][0].set_ylabel("Support MAPE")
    order = ["exact"] + sorted(k for k in handles if k != "exact")
    fig.legend(
        [handles[k] for k in order if k in handles],
        [k for k in order if k in handles],
        loc="center left", bbox_to_anchor=(1.0, 0.5), fontsize="small",
        title="Three Count-Min widths\nper point: same MAPE,\nstate within 1.5 MB",
        title_fontsize="x-small",
    )
    fig.suptitle(f"{dataset}: support error vs. state size")
    fig.tight_layout()
    tradeoff_path = out / "support_mape_vs_state_mb.png"
    fig.savefig(tradeoff_path, dpi=300, bbox_inches="tight")
    plt.close(fig)

    latency_groups = _latency_groups(timing_rows, dataset)
    if not latency_groups:
        raise ValueError(f"No latency_s values found for {dataset}")
    batch = _read_batch_latency(batch_latency, dataset)
    fig, ax = plt.subplots(figsize=(7.2, 4.5))
    for label in sorted({key[0] for key in latency_groups}):
        points = sorted(epoch for name, epoch in latency_groups if name == label)
        means, deviations = zip(*[
            _mean_std(latency_groups[(label, epoch)]) for epoch in points
        ])
        ax.errorbar(points, means, yerr=deviations, capsize=2, label=label.replace("A1 s", "S"),
                    markersize=7, linewidth=2, **SERIES_STYLE.get(label, {"marker": "o"}))
    batch_epochs = sorted(batch)
    ax.errorbar(
        batch_epochs,
        [batch[epoch]["mean_s"] for epoch in batch_epochs],
        yerr=[batch[epoch].get("std_s", 0) for epoch in batch_epochs],
        capsize=2, label="batch re-extraction", markersize=7, linewidth=2,
        **SERIES_STYLE["batch re-extraction"],
    )
    ax.set(xlabel="Epoch", ylabel="Latency (s)", title=f"{dataset}: latency per epoch" + (" (Kafka source)" if timing_results_csv else ""),
           xticks=batch_epochs or points, ylim=(0, None))
    ax.grid(True, alpha=0.3)
    ax.legend(ncol=2, fontsize="small")
    fig.tight_layout()
    latency_path = out / "latency_per_epoch.png"
    fig.savefig(latency_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    return [f1_path, tradeoff_path, latency_path]


def main() -> None:
    """Parse paths and generate the Section 5 evaluation outputs."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=str(KIT_DIR / "results/results_A.csv"))
    ap.add_argument("--output-dir", default=str(KIT_DIR / "results/figures"))
    ap.add_argument(
        "--batch-latency", default=str(KIT_DIR / "results/batch_reextraction.json"),
        help="JSON output from scripts_team/benchmark_batch.py",
    )
    ap.add_argument(
        "--timing-results",
        help="Optional Kafka-timing metrics CSV; F1 and trade-off plots still use --results",
    )
    ap.add_argument("--dataset", default="dblp")
    args = ap.parse_args()
    for path in generate_plots(
        args.results,
        args.output_dir,
        args.batch_latency,
        args.dataset,
        args.timing_results,
    ):
        print(path)


if __name__ == "__main__":
    main()
