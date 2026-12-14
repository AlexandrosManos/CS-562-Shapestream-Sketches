"""minCount must not come from equal HLL estimates.

On DBLP epoch 0, 34,084 of 34,085 articles had publishedInJournalVolume and both
sketches estimated 34,015, which exported a false sh:minCount 1.
Run from the kit folder: `python -m unittest tests.test_min_count_coverage -v`
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

KIT_DIR = Path(__file__).resolve().parents[1]
if str(KIT_DIR) not in sys.path:
    sys.path.insert(0, str(KIT_DIR))

from pyspark.sql import Row

from engine.cm_hash_hll import CmHashHLLManager
from engine.count_min import CountMinSketch, MultiplicitySketch
from engine.epoch_merge_hll import EpochMergeHLLManager
from engine.hll_sketches import encode_bin, register_and_rank
from engine.sketch_engine import SketchEngine

ARTICLE = "http://example.org/Article"
VOLUME = "http://example.org/publishedInJournalVolume"
P = 10
SUBJECTS = [f"http://example.org/article/{i}" for i in range(34_085)]


def _dropped_subject() -> str:
    """A subject whose removal leaves every register, so both HLLs stay identical."""
    bins = [register_and_rank(s, P) for s in SUBJECTS]
    top = {}
    for register, rank in bins:
        top[register] = max(top.get(register, 0), rank)
    return next(s for s, (register, rank) in zip(SUBJECTS, bins) if rank < top[register])


def _engine(hll) -> SketchEngine:
    engine = SketchEngine.__new__(SketchEngine)  # no Spark: current_stats reads only driver sketches
    engine._failed = False
    engine.hll = hll
    engine.multiplicity = MultiplicitySketch(1024, 4)
    return engine


def _s1_group(engine: SketchEngine, key, subjects) -> None:
    top = {}
    for s in subjects:
        register, rank = register_and_rank(s, P)
        top[register] = max(top.get(register, 0), rank)
    bins = [encode_bin(register, rank) for register, rank in top.items()]
    engine._apply_group(Row(key=list(key), added=len(subjects), removed=0, bins_added=bins, bins_removed=None))


class MinCountCoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.missing = _dropped_subject()
        cls.with_volume = [s for s in SUBJECTS if s != cls.missing]

    def _check(self, engine, holders, expected_min):
        engine.multiplicity.update(ARTICLE, VOLUME, 1, len(holders))
        classes, properties, _ = engine.current_stats()
        support, min_count, _ = properties[(ARTICLE, VOLUME)]
        self.assertEqual(min_count, expected_min)
        return classes[ARTICLE], support

    def _s1(self, holders):
        engine = _engine(EpochMergeHLLManager(P))
        _s1_group(engine, (ARTICLE,), SUBJECTS)
        _s1_group(engine, (ARTICLE, VOLUME), holders)
        engine.hll.end_epoch_cleanup(lambda key: None)
        return engine

    def _s2(self, holders):
        engine = _engine(CmHashHLLManager(P, 1024, 4, deletion_cms_factory=CountMinSketch))
        for s in SUBJECTS:
            engine.hll.add_item((ARTICLE,), s)
        for s in holders:
            engine.hll.add_item((ARTICLE, VOLUME), s)
        return engine

    def test_one_missing_entity_gives_min_count_zero(self):
        for build in (self._s1, self._s2):
            with self.subTest(strategy=build.__name__):
                engine = build(self.with_volume)
                key = (ARTICLE, VOLUME)
                # The hard case: both sketches agree, so only the member counts can tell.
                self.assertEqual(round(engine.hll.estimate(key)), round(engine.hll.estimate((ARTICLE,))))
                self._check(engine, self.with_volume, 0)

    def test_full_coverage_gives_min_count_one_and_full_support(self):
        for build in (self._s1, self._s2):
            with self.subTest(strategy=build.__name__):
                size, support = self._check(build(SUBJECTS), SUBJECTS, 1)
                self.assertEqual(support, size)

    def test_s1_member_counts_follow_deletions(self):
        engine = self._s1(SUBJECTS)
        engine._apply_group(Row(key=[ARTICLE, VOLUME], added=0, removed=1, bins_added=[], bins_removed=None))
        self.assertEqual(engine.hll.memberships((ARTICLE, VOLUME)), len(SUBJECTS) - 1)
        with self.assertRaises(ValueError):
            engine.hll.count_members((ARTICLE, VOLUME), -len(SUBJECTS))


class CandidateBytesTests(unittest.TestCase):
    def test_s2_counts_the_python_candidate_sets(self):
        hll = CmHashHLLManager(P, 1024, 4, deletion_cms_factory=CountMinSketch)
        for s in SUBJECTS[:2000]:
            hll.add_item((ARTICLE,), s)
        candidates = hll._groups[(ARTICLE,)].candidates
        measured = sys.getsizeof(candidates) + sum(sys.getsizeof(c) for c in candidates)
        self.assertEqual(hll.byte_size(), len(ARTICLE.encode()) + 4 + 8 + measured)
        self.assertEqual(hll.packed_candidate_bytes(), 3 * len(candidates))
        self.assertGreater(hll.byte_size(), 10 * hll.packed_candidate_bytes())


if __name__ == "__main__":
    unittest.main()
