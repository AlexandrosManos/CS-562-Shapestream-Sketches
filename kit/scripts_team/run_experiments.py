"""Automation entry point for Checkpoint 1 exact and Checkpoint 2 A1 grids."""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import shlex
import subprocess
import sys
import tempfile
from itertools import product
from pathlib import Path


HLL_VALUES = (10, 12, 14)
CM_WIDTH_VALUES = (1 << 10, 1 << 12, 1 << 14)
DATASETS = ("toy", "dblp")
TEAM = "A1"
RUNS_PER_CONFIG = 3
SPARK_SETTINGS = {"spark.sql.shuffle.partitions": "8"}
EVALUATION_THRESHOLDS = ((1.0, 0.0), (10.0, 0.1), (50.0, 0.25))
RUNNER_COMMAND_FILE = "runner_command.json"
DELETION_STRATEGIES = {
    "s1": "per-epoch HLL merge",
    "s2": "Count-Min over entity hashes",
}


def parameter_grid(
    hll_values=HLL_VALUES,
    cm_width_values=CM_WIDTH_VALUES,
    deletion_strategies=tuple(DELETION_STRATEGIES),
):
    """Yield the exact baseline and the full A1 deletion/HLL/CM grid."""
    yield ("exact", None, {}, {})
    for strategy, p, width in product(
        deletion_strategies, hll_values, cm_width_values
    ):
        yield ("A1", strategy, {"hll_p": p}, {"cm_width": width})


def machine_specs() -> dict:
    """Collect machine and Python fields for experiment manifests."""
    ram_gb = None
    if hasattr(os, "sysconf"):
        try:
            ram_gb = round(
                os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1024**3,
                2,
            )
        except (OSError, ValueError):
            pass
    return {
        "hostname": platform.node(),
        "cpu_cores": os.cpu_count(),
        "ram_gb": ram_gb,
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "processor": platform.processor() or "unknown",
    }


def append_run_metadata(results_csv: str, run_metadata: dict) -> None:
    """Insert or update one machine/configuration manifest entry."""
    path = Path(results_csv)
    path.parent.mkdir(parents=True, exist_ok=True)
    manifest = path.with_suffix(".manifest.json")
    current: list[dict] = []
    if manifest.exists():
        current = json.loads(manifest.read_text(encoding="utf-8"))
    identity = (
        run_metadata.get("dataset"),
        run_metadata.get("variant"),
        run_metadata.get("run"),
    )
    current = [
        item for item in current
        if (item.get("dataset"), item.get("variant"), item.get("run")) != identity
    ]
    current.append(run_metadata)
    manifest.write_text(json.dumps(current, indent=2) + "\n", encoding="utf-8")


def config_variant(variant: str, strategy: str | None, hll: dict, cm: dict) -> str:
    """Return the variant label recorded in evaluation results."""
    if variant == "exact":
        return "exact"
    return f"{variant}-{strategy}-p{hll['hll_p']}-w{cm['cm_width']}"


def prediction_run_dir(
    pred_root: Path,
    dataset: str,
    variant_name: str,
    run: int,
) -> Path:
    """Return the prediction directory for one dataset/configuration/run."""
    return pred_root / dataset / variant_name / f"run_{run}"


def predictions_complete(
    pred_dir: str | Path, epochs: list[int], command: list[str] | None = None
) -> bool:
    """Return whether every requested epoch file exists and, if given, was written by command."""
    pred = Path(pred_dir)
    if not epochs or not all((pred / f"epoch{epoch}.json").is_file() for epoch in epochs):
        return False
    if command is None:
        return True
    marker = pred / RUNNER_COMMAND_FILE
    return marker.is_file() and json.loads(marker.read_text(encoding="utf-8")) == command


def evaluated_epochs(
    results_csv: str | Path,
    dataset: str,
    variant_name: str,
    epochs: list[int],
) -> set[int]:
    """Return epochs with a complete row for each evaluation threshold."""
    path = Path(results_csv)
    if not path.is_file():
        return set()

    thresholds_by_epoch: dict[int, set[tuple[float, float]]] = {}
    with path.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if (
                row.get("team") != TEAM
                or row.get("dataset") != dataset
                or row.get("variant") != variant_name
            ):
                continue
            try:
                epoch = int(row["epoch"])
                threshold = (float(row["sigma"]), float(row["tau"]))
            except (KeyError, TypeError, ValueError):
                continue
            if epoch in epochs and threshold in EVALUATION_THRESHOLDS:
                thresholds_by_epoch.setdefault(epoch, set()).add(threshold)
    return {
        epoch for epoch, thresholds in thresholds_by_epoch.items()
        if set(EVALUATION_THRESHOLDS).issubset(thresholds)
    }


def _merge_evaluation_results(source: Path, destination: Path) -> None:
    """Merge newly evaluated rows without duplicating an existing metric key."""
    with source.open(newline="", encoding="utf-8") as f:
        source_reader = csv.DictReader(f)
        source_fields = source_reader.fieldnames
        if not source_fields:
            raise ValueError(f"Evaluation produced no CSV header: {source}")
        new_rows = list(source_reader)

    existing_rows = []
    existing_keys = set()
    if destination.exists():
        with destination.open(newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != source_fields:
                raise ValueError(
                    f"Results CSV columns do not match evaluator output: {destination}"
                )
            for row in reader:
                existing_rows.append(row)
                existing_keys.add(_evaluation_row_key(row))

    additions = []
    for row in new_rows:
        key = _evaluation_row_key(row)
        if key not in existing_keys:
            additions.append(row)
            existing_keys.add(key)
    if not additions:
        return

    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w",
        newline="",
        encoding="utf-8",
        dir=destination.parent,
        delete=False,
    ) as f:
        temporary_path = Path(f.name)
        writer = csv.DictWriter(f, fieldnames=source_fields)
        writer.writeheader()
        writer.writerows(existing_rows)
        writer.writerows(additions)
    temporary_path.replace(destination)


def _evaluation_row_key(row: dict) -> tuple:
    """Build the stable identity for one metrics CSV row."""
    return (
        row.get("team"),
        row.get("variant"),
        row.get("dataset"),
        int(row["epoch"]),
        float(row["sigma"]),
        float(row["tau"]),
    )


def run_evaluation(
    data_dir: str,
    pred_dir: str,
    results_csv: str,
    epochs: list[int] | None = None,
    kit_dir: str | None = None,
    variant_name: str | None = None,
) -> None:
    """Run evaluate.py for existing gold/prediction files."""
    data = Path(data_dir)
    pred = Path(pred_dir)
    gold_dir = data / "gold"
    gold_files = sorted(
        gold_dir.glob("epoch*.json"),
        key=lambda p: int(p.stem.removeprefix("epoch")),
    )
    if epochs is not None:
        gold_files = [
            p for p in gold_files
            if int(p.stem.removeprefix("epoch")) in epochs
        ]
    if not gold_files:
        raise FileNotFoundError(f"No gold files found in {gold_dir}")

    with tempfile.TemporaryDirectory(prefix="shapestream_eval_") as eval_dir:
        eval_results = Path(eval_dir) / "results.csv"
        for gold in gold_files:
            epoch = int(gold.stem.removeprefix("epoch"))
            predicted = pred / f"epoch{epoch}.json"
            if not predicted.exists():
                raise FileNotFoundError(
                    f"Prediction file missing: {predicted}. "
                    "The exact engine or sketch engine must generate it first."
                )
            eval_prediction = predicted
            if variant_name is not None:
                prediction_doc = json.loads(predicted.read_text(encoding="utf-8"))
                metadata = prediction_doc.get("meta")
                if not isinstance(metadata, dict):
                    raise ValueError(f"Prediction metadata must be an object: {predicted}")
                metadata["variant"] = variant_name
                eval_prediction = Path(eval_dir) / predicted.name
                eval_prediction.write_text(
                    json.dumps(prediction_doc, indent=1) + "\n",
                    encoding="utf-8",
                )

            run_info = pred / "run_info.json"
            cmd = [
                sys.executable, "-m", "shapestream.evaluate",
                "--gold", str(gold),
                "--pred", str(eval_prediction),
                "--results", str(eval_results),
            ]
            if run_info.exists():
                cmd.extend(["--run-info", str(run_info)])
            cwd = str(Path(kit_dir).resolve()) if kit_dir else None
            subprocess.run(cmd, check=True, cwd=cwd)
        _merge_evaluation_results(eval_results, Path(results_csv))


def run_engine_command(template: str, *, pred_dir: Path, kit_dir: Path, **values) -> None:
    """Run a supplied engine command and record it next to its predictions."""
    command = format_runner_command(template, pred_dir=pred_dir, kit_dir=kit_dir, **values)
    pred_dir.mkdir(parents=True, exist_ok=True)
    marker = pred_dir / RUNNER_COMMAND_FILE
    marker.unlink(missing_ok=True)
    subprocess.run(command, check=True, cwd=kit_dir)
    marker.write_text(json.dumps(command) + "\n", encoding="utf-8")


def format_runner_command(
    template: str,
    *,
    kit_dir: Path,
    data_dir: Path,
    pred_dir: Path,
    dataset: str,
    variant: str,
    strategy: str | None,
    hll: dict,
    cm: dict,
    run: int,
) -> list[str]:
    """Fill the engine command template with experiment-specific placeholders."""
    command = shlex.split(template)
    if not command:
        raise ValueError("--runner-command cannot be empty")
    values = {
        "kit_dir": str(kit_dir),
        "data_dir": str(data_dir),
        "pred_dir": str(pred_dir),
        "dataset": dataset,
        "variant": variant,
        "strategy": strategy or "exact",
        "hll_p": str(hll.get("hll_p", "")),
        "cm_width": str(cm.get("cm_width", "")),
        "run": str(run),
        "spark_settings": json.dumps(SPARK_SETTINGS, sort_keys=True),
    }
    try:
        return [part.format_map(values) for part in command]
    except KeyError as exc:
        raise ValueError(f"Unknown --runner-command placeholder: {exc.args[0]}") from exc


def main() -> None:
    """Parse experiment settings and execute or preview the configured grid."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--kit-dir", default="kit")
    ap.add_argument("--datasets", nargs="+", choices=DATASETS, default=["dblp"])
    ap.add_argument("--epochs", nargs="+", type=int)
    ap.add_argument("--runs", type=int, default=RUNS_PER_CONFIG)
    ap.add_argument(
        "--pred-root",
        help="Root containing <dataset>/<variant_config>/run_<n>/epoch<N>.json predictions",
    )
    ap.add_argument(
        "--runner-command",
        help=(
            "Optional engine command template; placeholders: {kit_dir}, {data_dir}, "
            "{pred_dir}, {dataset}, {variant}, {strategy}, {hll_p}, {cm_width}, "
            "{run}, {spark_settings}. Without it, predictions must already exist."
        ),
    )
    ap.add_argument("--results", default="results/results_A.csv")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    kit = Path(args.kit_dir).resolve()
    results = Path(args.results)
    if not results.is_absolute():
        results = kit / results

    if args.runs != RUNS_PER_CONFIG:
        ap.error(f"--runs must be {RUNS_PER_CONFIG} to match the reporting protocol")

    if args.dry_run:
        print(json.dumps({
            "runs_per_config": args.runs,
            "datasets": args.datasets,
            "grid": [
                {
                    "variant": config_variant(variant, strategy, hll, cm),
                    "strategy": strategy,
                    "deletion_strategy": DELETION_STRATEGIES.get(strategy),
                    "hll": hll,
                    "cm": cm,
                }
                for variant, strategy, hll, cm in parameter_grid()
            ],
            "machine": machine_specs(),
            "spark_settings": SPARK_SETTINGS,
        }, indent=2))
        return

    if not args.pred_root:
        ap.error("--pred-root is required")

    pred_root = Path(args.pred_root).resolve()
    for dataset in args.datasets:
        data_dir = kit / "data" / dataset
        gold_dir = data_dir / "gold"
        gold_epochs = sorted(
            int(path.stem.removeprefix("epoch"))
            for path in gold_dir.glob("epoch*.json")
        )
        if args.epochs is not None:
            missing_gold = sorted(set(args.epochs) - set(gold_epochs))
            if missing_gold:
                raise FileNotFoundError(
                    f"Gold files missing for {dataset} epochs {missing_gold} "
                    f"under {gold_dir}"
                )
            gold_epochs = [epoch for epoch in gold_epochs if epoch in args.epochs]
        if not gold_epochs:
            raise FileNotFoundError(f"No gold files found in {gold_dir}")

        for variant, strategy, hll, cm in parameter_grid():
            for run in range(1, args.runs + 1):
                variant_name = config_variant(variant, strategy, hll, cm)
                result_variant = f"{variant_name}-run{run}"
                pred_dir = prediction_run_dir(
                    pred_root, dataset, variant_name, run
                )
                run_values = dict(
                    kit_dir=kit, data_dir=data_dir, pred_dir=pred_dir, dataset=dataset,
                    variant=variant_name, strategy=strategy, hll=hll, cm=cm, run=run,
                )
                command = (
                    format_runner_command(args.runner_command, **run_values)
                    if args.runner_command else None
                )
                if command and not predictions_complete(pred_dir, gold_epochs, command):
                    run_engine_command(args.runner_command, **run_values)
                elif command:
                    print(
                        f"Skipping completed engine run: {dataset}/{variant_name}/run_{run}"
                    )

                completed_epochs = evaluated_epochs(
                    results, dataset, result_variant, gold_epochs
                )
                pending_epochs = [
                    epoch for epoch in gold_epochs if epoch not in completed_epochs
                ]
                if pending_epochs:
                    run_evaluation(
                        str(data_dir), str(pred_dir), str(results),
                        pending_epochs, str(kit), result_variant,
                    )
                else:
                    print(
                        f"Skipping completed evaluation: {dataset}/{result_variant}"
                    )
                metadata = {
                    "dataset": dataset,
                    "variant": variant_name,
                    "strategy": strategy,
                    "deletion_strategy": DELETION_STRATEGIES.get(strategy),
                    "run": run,
                    "hll_p": hll.get("hll_p"),
                    "cm_width": cm.get("cm_width"),
                    "spark_settings": SPARK_SETTINGS,
                    **machine_specs(),
                }
                append_run_metadata(str(results), metadata)


if __name__ == "__main__":
    main()
