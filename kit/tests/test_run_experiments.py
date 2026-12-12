from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


KIT_DIR = Path(__file__).resolve().parents[1]
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

from scripts_team.run_experiments import (
    CM_WIDTH_VALUES,
    DATASETS,
    DELETION_STRATEGIES,
    HLL_VALUES,
    config_variant,
    append_run_metadata,
    evaluated_epochs,
    format_runner_command,
    parameter_grid,
    prediction_run_dir,
    predictions_complete,
    run_engine_command,
    run_evaluation,
    _merge_evaluation_results,
)


class RunExperimentsTests(unittest.TestCase):
    def test_grid_includes_each_deletion_strategy_and_unique_variant_name(self):
        grid = list(parameter_grid())
        self.assertEqual(
            len(grid),
            1 + len(DELETION_STRATEGIES) * len(HLL_VALUES) * len(CM_WIDTH_VALUES),
        )
        variant_names = {
            config_variant(variant, strategy, hll, cm)
            for variant, strategy, hll, cm in grid
        }
        self.assertEqual(len(variant_names), len(grid))
        self.assertIn("A1-s1-p12-w4096", variant_names)

    def test_prediction_directories_are_unique_per_dataset_config_and_run(self):
        pred_root = Path("/predictions")
        prediction_dirs = [
            prediction_run_dir(
                pred_root,
                dataset,
                config_variant(variant, strategy, hll, cm),
                run,
            )
            for dataset in DATASETS
            for variant, strategy, hll, cm in parameter_grid()
            for run in range(1, 4)
        ]

        self.assertEqual(len(prediction_dirs), len(set(prediction_dirs)))
        self.assertEqual(
            prediction_run_dir(pred_root, "toy", "exact", 1),
            pred_root / "toy" / "exact" / "run_1",
        )

    def test_completed_predictions_require_every_requested_epoch(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            pred_dir = Path(temp_dir)
            (pred_dir / "epoch0.json").write_text("{}", encoding="utf-8")

            self.assertFalse(predictions_complete(pred_dir, [0, 1]))
            (pred_dir / "epoch1.json").write_text("{}", encoding="utf-8")
            self.assertTrue(predictions_complete(pred_dir, [0, 1]))

    def test_completed_run_is_reused_only_by_the_same_command(self):
        template = (
            f"{sys.executable} -c \"import pathlib, sys; "
            "[pathlib.Path(sys.argv[1], 'epoch%d.json' % k).write_text('x') for k in (0, 1)]\" "
            "{pred_dir} --source file"
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            values = dict(
                kit_dir=KIT_DIR, data_dir=Path(temp_dir), pred_dir=Path(temp_dir) / "run_1",
                dataset="toy", variant="exact", strategy=None, hll={}, cm={}, run=1,
            )
            file_command = format_runner_command(template, **values)
            kafka_command = format_runner_command(template.replace("file", "kafka"), **values)
            self.assertFalse(predictions_complete(values["pred_dir"], [0, 1], file_command))

            run_engine_command(template, **values)
            self.assertTrue(predictions_complete(values["pred_dir"], [0, 1], file_command))
            self.assertFalse(predictions_complete(values["pred_dir"], [0, 1], kafka_command))

    def test_evaluated_epochs_requires_all_threshold_rows(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            results = Path(temp_dir) / "results.csv"
            results.write_text(
                "team,variant,dataset,epoch,sigma,tau\n"
                "A1,A1-s1-run1,toy,0,1,0.0\n"
                "A1,A1-s1-run1,toy,0,10,0.1\n"
                "A1,A1-s1-run1,toy,1,1,0.0\n",
                encoding="utf-8",
            )
            with results.open("a", encoding="utf-8") as f:
                f.write(
                    "B1,A1-s1-run1,toy,1,1,0.0\n"
                    "B1,A1-s1-run1,toy,1,10,0.1\n"
                    "B1,A1-s1-run1,toy,1,50,0.25\n"
                )

            self.assertEqual(
                evaluated_epochs(results, "toy", "A1-s1-run1", [0, 1]),
                set(),
            )
            with results.open("a", encoding="utf-8") as f:
                f.write("A1,A1-s1-run1,toy,0,50,0.25\n")
                f.write("A1,A1-s1-run1,toy,1,10,0.1\n")
                f.write("A1,A1-s1-run1,toy,1,50,0.25\n")

            self.assertEqual(
                evaluated_epochs(results, "toy", "A1-s1-run1", [0, 1]),
                {0, 1},
            )

    def test_run_metadata_is_upserted_for_same_dataset_config_and_run(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            results = Path(temp_dir) / "results.csv"
            first = {"dataset": "toy", "variant": "exact", "run": 1, "attempt": 1}
            updated = {"dataset": "toy", "variant": "exact", "run": 1, "attempt": 2}

            append_run_metadata(str(results), first)
            append_run_metadata(str(results), updated)

            manifest = json.loads(results.with_suffix(".manifest.json").read_text())
            self.assertEqual(manifest, [updated])

    def test_evaluation_merge_does_not_duplicate_existing_metric_rows(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            existing = root / "results.csv"
            new = root / "new.csv"
            header = "team,variant,dataset,epoch,sigma,tau,f1\n"
            row0 = "A1,A1-run1,toy,0,10,0.1,0.8\n"
            row1 = "A1,A1-run1,toy,1,10,0.1,0.9\n"
            existing.write_text(header + row0, encoding="utf-8")
            new.write_text(header + row0 + row1, encoding="utf-8")

            _merge_evaluation_results(new, existing)

            self.assertEqual(existing.read_text(encoding="utf-8"), header + row0 + row1)

    def test_evaluation_uses_configured_variant_without_mutating_prediction(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            data_dir = root / "data"
            gold_dir = data_dir / "gold"
            pred_dir = root / "predictions"
            gold_dir.mkdir(parents=True)
            pred_dir.mkdir()
            (gold_dir / "epoch0.json").write_text("{}", encoding="utf-8")
            prediction_path = pred_dir / "epoch0.json"
            original_prediction = {"meta": {"variant": "A1"}}
            prediction_path.write_text(
                json.dumps(original_prediction), encoding="utf-8"
            )

            evaluated_prediction = {}

            def capture_evaluation(command, **_kwargs):
                pred_arg = command[command.index("--pred") + 1]
                evaluated_prediction.update(
                    json.loads(Path(pred_arg).read_text(encoding="utf-8"))
                )
                results_arg = Path(command[command.index("--results") + 1])
                results_arg.write_text(
                    "team,variant,dataset,epoch,sigma,tau\n",
                    encoding="utf-8",
                )

            with patch(
                "scripts_team.run_experiments.subprocess.run",
                side_effect=capture_evaluation,
            ):
                run_evaluation(
                    str(data_dir),
                    str(pred_dir),
                    str(root / "results.csv"),
                    epochs=[0],
                    variant_name="A1-s1-p12-w4096",
                )

            self.assertEqual(
                evaluated_prediction["meta"]["variant"],
                "A1-s1-p12-w4096",
            )
            self.assertEqual(
                json.loads(prediction_path.read_text(encoding="utf-8")),
                original_prediction,
            )


if __name__ == "__main__":
    unittest.main()
