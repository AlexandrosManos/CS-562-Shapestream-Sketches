"""Checkpoint 2 tests for the Count-Min sketches (Member 3).

Run from the kit folder inside the course container: `python -m unittest tests.test_count_min -v`
The end-to-end tests need Spark and run only with SHAPESTREAM_RUN_SKETCH_E2E=1.
"""

from __future__ import annotations

import collections
import importlib.util
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


KIT_DIR = Path(__file__).resolve().parents[1]
FIXTURE_DIR = KIT_DIR / "tests" / "fixtures" / "cp2_sketch_deltas"
CP1_CONTRACT_DIR = KIT_DIR / "examples_contract"
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

from engine.count_min import CountMinSketch, MultiplicitySketch
from engine.hll_sketches import group_key_bytes
from shapestream.common import read_stats

GRID_WIDTHS = (1 << 10, 1 << 12, 1 << 14)
ART = "http://example.org/Article"
AUTH = "http://example.org/author"


def _random_keys(rng: random.Random, n: int) -> list:
    """Return n distinct value-like and multiplicity-like keys."""
    keys = set()
    while len(keys) < n:
        cls, p = f"C{rng.randrange(5)}", f"p{rng.randrange(8)}"
        if rng.random() < 0.5:
            keys.add((cls, p, f"v{rng.randrange(10**6)}", "literal", "xsd:string", None))
        else:
            keys.add((cls, p, rng.randrange(1, 10**6)))
    return sorted(keys, key=repr)


def _row_sums(cms: CountMinSketch) -> list:
    return [sum(cms._counts[r * cms.width:(r + 1) * cms.width]) for r in range(cms.depth)]


class CountMinTests(unittest.TestCase):
    def test_exact_without_collisions(self):
        rng = random.Random(1)
        truth = {key: rng.randint(1, 50) for key in _random_keys(rng, 300)}
        cms = CountMinSketch(1 << 14, 4)
        for key, count in truth.items():
            cms.update(key, count)
        for key, count in truth.items():
            self.assertEqual(cms.estimate(key), count)
        self.assertEqual(cms.estimate((ART, AUTH, 1)), 0)
        self.assertEqual(cms.total(), sum(truth.values()))

    def test_never_underestimates_under_collisions(self):
        rng = random.Random(2)
        keys = _random_keys(rng, 200)
        cms = CountMinSketch(16, 4)
        truth = collections.Counter()
        for step in range(2000):
            key = rng.choice(keys)
            delta = -rng.randint(1, truth[key]) if truth[key] and rng.random() < 0.45 else rng.randint(1, 3)
            cms.update(key, delta)
            truth[key] += delta
            if step % 100 == 0:
                self.assertTrue(all(cms.estimate(k) >= truth[k] for k in keys))
                self.assertEqual(_row_sums(cms), [sum(truth.values())] * 4)
        self.assertTrue(any(cms.estimate(k) > truth[k] for k in keys))

    def test_insert_then_delete_everything_restores_zero(self):
        rng = random.Random(3)
        keys = _random_keys(rng, 150)
        cms = CountMinSketch(8, 4)
        inserted = [(rng.choice(keys), rng.randint(1, 5)) for _ in range(1500)]
        for key, delta in inserted:
            cms.update(key, delta)
        rng.shuffle(inserted)
        for key, delta in inserted:
            cms.update(key, -delta)
        self.assertEqual(set(cms._counts), {0})

    def test_invalid_deletion_raises_and_leaves_sketch_unchanged(self):
        cms = CountMinSketch(1 << 14, 4)
        cms.update(("x",), 2)
        before = bytes(cms._counts)
        for key, delta in ((("absent",), -1), (("x",), -3)):
            with self.assertRaises(ValueError):
                cms.update(key, delta)
        self.assertEqual(bytes(cms._counts), before)
        cms.update(("x",), -2)
        self.assertEqual(cms.estimate(("x",)), 0)

    def test_valid_deletion_of_colliding_key_never_raises(self):
        cms = CountMinSketch(1, 4)
        for key, delta in ((("a",), 1), (("b",), 1), (("a",), -1), (("b",), -1)):
            cms.update(key, delta)
        self.assertEqual(cms.total(), 0)

    def test_keys_of_different_types_are_distinct(self):
        cms = CountMinSketch(1 << 14, 4)
        cms.update(("c", "p", 1), 1)
        cms.update(("c", None), 2)
        cms.update((("C", "p", "T"), 3, 5), 3)
        self.assertEqual(cms.estimate(("c", "p", "1")), 0)
        self.assertEqual(cms.estimate(("c", "null")), 0)
        self.assertEqual(cms.estimate(("C", "p", "T", 3, 5)), 0)
        self.assertEqual(cms.estimate((("C", "p", "T"), 3, 5)), 3)

    def test_positions_are_the_same_in_another_process(self):
        keys = [("c", "p", 1), ("c", None), (("C", "p", "T"), 3, 5)]
        expected = [CountMinSketch(1 << 12, 4, seed=7)._positions(k) for k in keys]
        script = ("import json; from engine.count_min import CountMinSketch\n"
                  f"print(json.dumps([CountMinSketch(1 << 12, 4, seed=7)._positions(k) for k in {keys!r}]))")
        for hashseed in ("0", "12345"):
            env = {**os.environ, "PYTHONHASHSEED": hashseed}
            out = subprocess.run([sys.executable, "-c", script], cwd=KIT_DIR, env=env,
                                 capture_output=True, text=True, check=True).stdout
            self.assertEqual(json.loads(out), expected)

    def test_state_bytes_and_shape(self):
        self.assertEqual([CountMinSketch(w, 4).state_bytes() // 1024 for w in GRID_WIDTHS], [32, 128, 512])
        for width, depth in ((0, 4), (16, 0), (16, 9)):
            with self.assertRaises(ValueError):
                CountMinSketch(width, depth)

    def test_error_stays_within_bound(self):
        rng = random.Random(5)
        truth = {key: rng.randint(1, 9) for key in _random_keys(rng, 4000)}
        cms = CountMinSketch(1 << 10, 4)
        for key, count in truth.items():
            cms.update(key, count)
        epsilon, delta, bound = cms.error_bound()
        self.assertAlmostEqual(bound, epsilon * sum(truth.values()))
        errors = [cms.estimate(k) - count for k, count in truth.items()]
        self.assertGreater(max(errors), 0)
        self.assertLessEqual(sum(e > bound for e in errors) / len(errors), delta)


class MultiplicitySketchTests(unittest.TestCase):
    def test_max_count_tracks_largest_live_k(self):
        ms = MultiplicitySketch(1 << 14, 4)
        self.assertEqual(ms.max_count(ART, AUTH), 1)
        ms.update(ART, AUTH, 1, 2)
        ms.update(ART, AUTH, 4, 1)
        ms.update(ART, AUTH, "2", 3)
        self.assertEqual(ms.max_count(ART, AUTH), 4)
        self.assertEqual(ms.candidates[(ART, AUTH)], {1, 2, 4})

    def test_deletion_lowering_max_count(self):
        ms = MultiplicitySketch(1 << 14, 4)
        ms.update(ART, AUTH, 3, 1)
        ms.update(ART, AUTH, 1, 1)
        ms.update(ART, AUTH, 3, -1)
        ms.update(ART, AUTH, 1, 1)
        self.assertEqual(ms.max_count(ART, AUTH), 1)
        self.assertEqual(ms.candidates[(ART, AUTH)], {1})
        ms.update(ART, AUTH, 3, 1)
        self.assertEqual(ms.max_count(ART, AUTH), 3)

    def test_invalid_k_is_rejected(self):
        ms = MultiplicitySketch(1 << 14, 4)
        for bad in (0, -1, "0", "x"):
            with self.assertRaises(ValueError):
                ms.update(ART, AUTH, bad, 1)
        self.assertEqual(ms.candidates, {})

    def test_retain_forgets_inactive_groups(self):
        ms = MultiplicitySketch(1 << 14, 4)
        for group in ((ART, AUTH), (ART, "p2"), ("Other", "p3")):
            ms.update(*group, 2, 1)
        ms.retain([(ART, AUTH), ("never", "seen")])
        self.assertEqual(set(ms.candidates), {(ART, AUTH)})

    def test_metadata_bytes_matches_sketch_engine(self):
        ms = MultiplicitySketch(1 << 12, 4)
        entries = {(ART, AUTH): {1, 2, 5}, (ART, "http://example.org/café"): {1}}
        for (cls, p), ks in entries.items():
            for k in ks:
                ms.update(cls, p, k, 1)
        expected = sum(group_key_bytes(group) + sys.getsizeof(ms.candidates[group]) + 28 * len(ks)
                       for group, ks in entries.items())
        self.assertEqual(ms.metadata_bytes(), expected)
        self.assertEqual(ms.state_bytes(), (1 << 12) * 4 * 8)

    def test_phantom_maximum_under_collisions(self):
        ms = MultiplicitySketch(1, 1)
        ms.update(ART, AUTH, 2, 1)
        ms.update(ART, AUTH, 1, 1)
        ms.update(ART, AUTH, 2, -1)
        self.assertEqual(ms.max_count(ART, AUTH), 2)
        ms.update(ART, AUTH, 1, -1)
        self.assertEqual(ms.max_count(ART, AUTH), 1)

    def test_max_count_never_below_truth(self):
        rng = random.Random(10)
        ms = MultiplicitySketch(8, 4)
        truth = collections.Counter()
        for _ in range(1500):
            k = rng.randint(1, 12)
            delta = -1 if truth[k] and rng.random() < 0.5 else 1
            ms.update(ART, AUTH, k, delta)
            truth[k] += delta
            live = [key for key, count in truth.items() if count]
            if live:
                self.assertGreaterEqual(ms.max_count(ART, AUTH), max(live))


class Cp2ContractReplayTests(unittest.TestCase):
    def _replay(self, width: int):
        """Replay the CP2 fixture deltas into sketches and exact counters, epoch by epoch."""
        value_cms, mult = CountMinSketch(width, 4), MultiplicitySketch(width, 4)
        exact_values, exact_mult = collections.Counter(), collections.Counter()
        for epoch in range(5):
            path = FIXTURE_DIR / f"4_sketch_deltas_epoch{epoch}.json"
            if not path.exists():
                self.skipTest(f"missing fixture {path}")
            deltas = json.loads(path.read_text(encoding="utf-8"))
            for row in deltas["value_frequency_deltas"]:
                key = (row["cls"], row["p"], row["o"], row["okind"], row["dt"], row["lang"])
                value_cms.update(key, row["delta"])
                exact_values[key] += row["delta"]
            for row in deltas["multiplicity_deltas"]:
                mult.update(row["cls"], row["p"], row["k"], row["delta"])
                exact_mult[(row["cls"], row["p"], row["k"])] += row["delta"]
            yield epoch, value_cms, mult, exact_values, exact_mult

    def test_estimates_equal_exact_counts(self):
        for width in (GRID_WIDTHS[0], GRID_WIDTHS[-1]):
            for epoch, value_cms, mult, exact_values, exact_mult in self._replay(width):
                for key, count in exact_values.items():
                    self.assertEqual(value_cms.estimate(key), count, f"epoch {epoch}")
                for key, count in exact_mult.items():
                    self.assertEqual(mult.cms.estimate(key), count, f"epoch {epoch}")

    def test_max_count_matches_expected_stats(self):
        for epoch, _, mult, _, _ in self._replay(1 << 14):
            # epochs 0-2 are the CP1 contract files, epochs 3-4 come from the CP2 contract
            folder = CP1_CONTRACT_DIR if epoch <= 2 else FIXTURE_DIR
            _, _, properties, _ = read_stats(str(folder / f"3_expected_stats_epoch{epoch}.json"))
            for (cls, p), (_, _, max_count) in properties.items():
                self.assertEqual(mult.max_count(cls, p), max_count, f"epoch {epoch}: {cls} {p}")


@unittest.skipUnless(os.environ.get("SHAPESTREAM_RUN_SKETCH_E2E") == "1", "set SHAPESTREAM_RUN_SKETCH_E2E=1")
@unittest.skipUnless(importlib.util.find_spec("pyspark"), "pyspark is not installed")
class SketchEngineEndToEndTests(unittest.TestCase):
    def _check(self, strategy: str):
        """Run the sketch engine on toy through the runner and require F1 >= 0.9 at every epoch."""
        from shapestream.evaluate import evaluate

        stream = KIT_DIR / "data" / "toy" / "streams" / "full"
        gold_dir = KIT_DIR / "data" / "toy" / "gold"
        with tempfile.TemporaryDirectory(prefix=f"shapestream_sketch_{strategy}_") as out:
            cmd = [sys.executable, "-m", "engine.streaming_runner", "--stream", str(stream), "--out", out,
                   "--engine", "sketch", "--hll-p", "14", "--cm-width", str(1 << 14), "--deletions", strategy]
            done = subprocess.run(cmd, cwd=KIT_DIR, capture_output=True, text=True)
            self.assertEqual(done.returncode, 0, done.stderr[-4000:])
            golds = sorted(gold_dir.glob("epoch*.json"))
            self.assertEqual(len(golds), 3)
            for gold in golds:
                _, rows, extra = evaluate(str(gold), str(Path(out) / gold.name))
                row = next(r for r in rows if (r["sigma"], r["tau"]) == (10, 0.1))
                print(f"[e2e {strategy}] {gold.stem}: F1={row['f1']} MAPE={row['support_mape']} "
                      f"cardinality_acc={extra['cardinality_accuracy']}", file=sys.stderr)
                self.assertGreaterEqual(row["f1"], 0.9, gold.stem)

    def test_epoch_merge_strategy_s1(self):
        self._check("s1")

    def test_cm_hash_strategy_s2(self):
        self._check("s2")


if __name__ == "__main__":
    unittest.main()
