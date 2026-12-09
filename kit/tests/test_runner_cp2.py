"""Checkpoint 2 tests for engine/streaming_runner.py (Member 1).

The sketch engine does not exist yet, so a fake one stands in for it: it gives
the reference statistics and remembers how the runner built it.

Run from the kit folder inside the course container:

    python -m unittest tests.test_runner_cp2 -v
"""
from __future__ import annotations

import csv
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

KIT_DIR = Path(__file__).resolve().parents[1]
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

import engine.streaming_runner as runner_module  # noqa: E402
import tests.test_streaming_runner as base  # noqa: E402
from engine.reference_engine import ReferenceEngine  # noqa: E402
from engine.streaming_runner import (  # noqa: E402
    check_sketch_grid, config_name, main, normalize_strategy,
)
from shapestream.common import read_stats  # noqa: E402
from shapestream.spark_io import get_spark  # noqa: E402


class FakeSketchEngine(ReferenceEngine):
    """Stands in for SketchEngine: reference statistics, remembers its settings."""
    built: list[dict] = []

    def __init__(self, spark, **params):
        super().__init__(spark)
        FakeSketchEngine.built.append(params)

    def state_breakdown(self) -> dict:
        return {"graph_bytes": 1000 + len(self.triples), "sketch_bytes": 200, "auxiliary_bytes": 30}


class FakeExactEngine(ReferenceEngine):
    """Stands in for ExactEngine, so a test can see which engine the runner built."""
    built: list[dict] = []

    def __init__(self, spark, **params):
        super().__init__(spark)
        FakeExactEngine.built.append(params)


class RunnerCp2Tests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("test_runner_cp2")
        cls.tmp = Path(tempfile.mkdtemp(prefix="runner_cp2_"))
        cls.stream = base.write_mock_stream(cls.tmp / "stream")

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        self._engines = dict(runner_module.ENGINES)
        runner_module.ENGINES["sketch"] = (__name__, "FakeSketchEngine")
        runner_module.ENGINES["exact"] = (__name__, "FakeExactEngine")
        FakeSketchEngine.built.clear()
        FakeExactEngine.built.clear()

    def tearDown(self):
        runner_module.ENGINES.clear()
        runner_module.ENGINES.update(self._engines)

    def _out(self, name: str) -> Path:
        d = self.tmp / f"{self.id().rsplit('.', 1)[-1]}_{name}"
        shutil.rmtree(d, ignore_errors=True)
        return d

    def _run(self, out: Path, *args: str) -> None:
        main(["--stream", str(self.stream), "--dataset", "mock", "--out", str(out), *args])

    def assert_expected_stats(self, out: Path) -> None:
        for k in range(3):
            self.assertEqual(read_stats(str(base.CONTRACT_DIR / f"3_expected_stats_epoch{k}.json"))[1:],
                             read_stats(str(out / f"epoch{k}.json"))[1:], f"epoch {k}")

    # Strategy names and the grid
    def test_strategy_names_and_aliases(self):
        self.assertEqual(normalize_strategy(None), "epoch_merge")
        self.assertEqual(normalize_strategy(""), "epoch_merge")
        self.assertEqual(normalize_strategy("epoch_merge"), "epoch_merge")
        self.assertEqual(normalize_strategy("cm_hash"), "cm_hash")
        self.assertEqual(normalize_strategy("s1"), "epoch_merge")
        self.assertEqual(normalize_strategy(" S2 "), "cm_hash")
        with self.assertRaises(ValueError):
            normalize_strategy("hll_merge")

    def test_config_name_always_holds_the_strategy(self):
        self.assertEqual(config_name("sketch", 12, 4096), "sketch_p12_w4096_epoch_merge")
        self.assertEqual(config_name("sketch", 10, 1024, "s2"), "sketch_p10_w1024_cm_hash")
        self.assertEqual(config_name("exact", 12, 4096, "cm_hash"), "exact")

    def test_grid_check(self):
        for p in (10, 12, 14):
            for w in (1024, 4096, 16384):
                check_sketch_grid(p, w, 4)
        for bad in ((11, 4096, 4), (12, 2048, 4), (12, 4096, 2), (None, 4096, 4)):
            with self.assertRaises(ValueError):
                check_sketch_grid(*bad)

    def test_sketch_run_gets_normalized_settings(self):
        out = self._out("out")
        self._run(out, "--engine", "sketch", "--hll-p", "14", "--cm-width", "16384", "--deletions", "s2")
        [params] = FakeSketchEngine.built
        self.assertEqual({k: params[k] for k in ("hll_p", "cm_width", "cm_depth", "deletions")},
                         {"hll_p": 14, "cm_width": 16384, "cm_depth": 4, "deletions": "cm_hash"})
        self.assertEqual(read_stats(str(out / "epoch0.json"))[0]["variant"], "sketch_p14_w16384_cm_hash")
        self.assert_expected_stats(out)

    def test_unknown_strategy_and_off_grid_values_stop_the_run(self):
        for args in (["--deletions", "hll_merge"], ["--hll-p", "11"], ["--cm-width", "2048"]):
            with self.subTest(args), self.assertRaises(SystemExit):
                self._run(self._out("out"), "--engine", "sketch", *args)
        self.assertEqual(FakeSketchEngine.built, [])

    def test_allow_off_grid_for_test_runs(self):
        self._run(self._out("out"), "--engine", "sketch", "--hll-p", "8", "--allow-off-grid")
        self.assertEqual(FakeSketchEngine.built[0]["hll_p"], 8)

    # One command template for the whole grid (run_experiments.py --runner-command)
    TEMPLATE = "--engine sketch --hll-p {hll_p} --cm-width {cm_width} --deletions {strategy}"

    def _grid_args(self, strategy: str, hll_p: str, cm_width: str) -> list[str]:
        """Fill the template the way run_experiments.run_engine_command does."""
        values = {"strategy": strategy, "hll_p": hll_p, "cm_width": cm_width}
        return [part.format_map(values) for part in shlex.split(self.TEMPLATE)]

    def test_grid_template_runs_the_exact_baseline(self):
        out = self._out("out")
        self._run(out, *self._grid_args("exact", "", ""))
        self.assertEqual(len(FakeExactEngine.built), 1)
        self.assertEqual(FakeSketchEngine.built, [])
        self.assertNotIn("hll_p", FakeExactEngine.built[0])
        self.assertEqual(read_stats(str(out / "epoch0.json"))[0]["variant"], "exact")
        self.assert_expected_stats(out)

    def test_grid_template_runs_a_sketch_config(self):
        out = self._out("out")
        self._run(out, *self._grid_args("s1", "12", "4096"))
        self.assertEqual(FakeExactEngine.built, [])
        [params] = FakeSketchEngine.built
        self.assertEqual((params["hll_p"], params["cm_width"], params["deletions"]), (12, 4096, "epoch_merge"))

    def test_sketch_engine_needs_its_settings(self):
        with self.assertRaises(SystemExit):
            self._run(self._out("out"), *self._grid_args("s1", "", "4096"))
        self.assertEqual(FakeSketchEngine.built, [])

    # Run settings and state breakdown in run_info.json
    def _run_info(self, out: Path) -> dict:
        return json.loads((out / "run_info.json").read_text())

    def test_run_info_records_the_run_settings(self):
        out = self._out("out")
        with mock.patch.dict(os.environ, {"SHAPESTREAM_GRAPH_COMPRESSION": "zstd"}):
            self._run(out, *self._grid_args("s2", "10", "1024"))
        info = self._run_info(out)
        self.assertEqual(sorted(info), ["0", "1", "2", "config"])
        config = info["config"]
        self.assertEqual((config["engine"], config["dataset"], config["source"]), ("sketch", "mock", "file"))
        self.assertEqual(config["sketch"], {"hll_p": 10, "cm_width": 1024, "cm_depth": 4,
                                            "deletions": "cm_hash", "allow_off_grid": False})
        self.assertEqual(config["env"].get("SHAPESTREAM_GRAPH_COMPRESSION"), "zstd")
        for field in ("version", "master", "shuffle_partitions"):
            self.assertIsNotNone(config["spark"][field], field)

    def test_exact_run_records_no_sketch_settings(self):
        out = self._out("out")
        self._run(out, *self._grid_args("exact", "", ""))
        config = self._run_info(out)["config"]
        self.assertEqual(config["engine"], "exact")
        self.assertNotIn("sketch", config)

    def test_state_breakdown_is_added_when_the_engine_reports_it(self):
        sketch_out, exact_out = self._out("sketch"), self._out("exact")
        self._run(sketch_out, *self._grid_args("s1", "12", "4096"))
        self._run(exact_out, *self._grid_args("exact", "", ""))
        for k in ("0", "1", "2"):
            epoch = self._run_info(sketch_out)[k]
            self.assertEqual((epoch["sketch_bytes"], epoch["auxiliary_bytes"]), (200, 30))
            self.assertGreater(epoch["graph_bytes"], 1000)
            self.assertFalse(set(self._run_info(exact_out)[k]) & {"graph_bytes", "sketch_bytes", "auxiliary_bytes"})

    def test_evaluate_still_reads_run_info(self):
        """shapestream.evaluate --run-info takes the epoch entry and ignores "config"."""
        out = self._out("out")
        self._run(out, *self._grid_args("s1", "12", "4096"))
        results = out / "results.csv"
        subprocess.run([sys.executable, "-m", "shapestream.evaluate",
                        "--gold", str(base.CONTRACT_DIR / "3_expected_stats_epoch1.json"),
                        "--pred", str(out / "epoch1.json"), "--run-info", str(out / "run_info.json"),
                        "--results", str(results)], cwd=KIT_DIR, check=True, capture_output=True)
        with results.open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 3)
        epoch1 = self._run_info(out)["1"]
        for row in rows:
            self.assertEqual(float(row["latency_s"]), epoch1["latency_s"])
            self.assertEqual(float(row["state_mb"]), epoch1["state_mb"])
        # the mock is tiny: only sigma = 1 has constraints, the stricter rows are empty
        self.assertEqual(next(r for r in rows if r["sigma"] == "1")["f1"], "1.0")


if __name__ == "__main__":
    unittest.main()
