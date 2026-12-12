"""Signed Count-Min sketches for value frequencies and maxCount (Member 3 — Checkpoint 2)."""
from __future__ import annotations

import hashlib
import json
import math
import struct
import sys
from array import array
from typing import Dict, Iterable, List, Set, Tuple


def cell_indices(key, width: int, depth: int, seed: int = 0) -> List[int]:
    """Counter index of key in every row; Spark calls this too, so both sides hash alike."""
    hasher = hashlib.blake2b(json.dumps(key, separators=(",", ":")).encode(),
                             digest_size=8 * depth, salt=seed.to_bytes(16, "little"))
    return [row * width + word % width for row, word in enumerate(struct.unpack(f"<{depth}Q", hasher.digest()))]


class CountMinSketch:
    """depth x width signed counters with linear updates, so a deletion exactly undoes its insertion."""

    def __init__(self, width: int, depth: int, seed: int = 0) -> None:
        """Allocate zeroed counters; one BLAKE2b digest (salted by seed) gives a column per row."""
        if width < 1 or not 1 <= depth <= 8:
            raise ValueError("Count-Min needs width >= 1 and 1 <= depth <= 8")
        self.width = width
        self.depth = depth
        self.seed = seed
        self._counts = array("q", bytes(8 * width * depth))
        self._hasher = hashlib.blake2b(digest_size=8 * depth, salt=seed.to_bytes(16, "little"))
        self._words = struct.Struct(f"<{depth}Q").unpack

    def _positions(self, key: tuple) -> List[int]:
        """Return the counter index of key in every row."""
        return self._positions_of(json.dumps(key, separators=(",", ":")).encode())

    def _positions_of(self, payload: bytes) -> List[int]:
        hasher = self._hasher.copy()
        hasher.update(payload)
        width = self.width
        return [row * width + word % width for row, word in enumerate(self._words(hasher.digest()))]

    def update(self, key: tuple, delta: int) -> None:
        """Add delta to key on every row; reject a deletion that would make its estimate negative."""
        counts = self._counts
        positions = self._positions(key)
        if delta < 0 and min([counts[i] for i in positions]) + delta < 0:
            raise ValueError(f"Count-Min deletion below zero for key {key}")
        for i in positions:
            counts[i] += delta

    def add_cells(self, cells: Iterable[Tuple[int, int]]) -> None:
        """Add pre-aggregated (counter index, delta) pairs; reject a batch that leaves a counter negative."""
        counts = self._counts
        touched = []
        for i, delta in cells:
            counts[i] += delta
            touched.append(i)
        if touched and min([counts[i] for i in touched]) < 0:
            raise ValueError("Count-Min deletion below zero")

    def estimate(self, key: tuple) -> int:
        """Return the minimum counter of key (never below its true frequency)."""
        counts = self._counts
        return min([counts[i] for i in self._positions(key)])

    def estimate_encoded(self, payload: bytes) -> int:
        """estimate() for a key already in its compact JSON form, for callers that build it faster."""
        counts = self._counts
        return min([counts[i] for i in self._positions_of(payload)])

    def total(self) -> int:
        """Return the total mass N (every row sums to it)."""
        return sum(self._counts[: self.width])

    def error_bound(self) -> Tuple[float, float, float]:
        """Return (e/width, e^-depth, e/width * N): estimate <= true + e/width * N with prob. 1 - e^-depth."""
        epsilon = math.e / self.width
        return epsilon, math.exp(-self.depth), epsilon * self.total()

    def state_bytes(self) -> int:
        """Return the counter bytes."""
        return len(self._counts) * self._counts.itemsize


class MultiplicitySketch:
    """maxCount estimator: a (cls, p, k) Count-Min plus the candidate k values of each (cls, p)."""

    def __init__(self, width: int, depth: int, seed: int = 0) -> None:
        """Create the multiplicity sketch and an empty candidate index."""
        self.cms = CountMinSketch(width, depth, seed)
        self.candidates: Dict[Tuple[str, str], Set[int]] = {}

    def update(self, cls: str, p: str, k: int, delta: int) -> None:
        """Add delta subjects of cls with exactly k values of p (Spark gives k as a string)."""
        k = int(k)
        if k < 1:
            raise ValueError(f"multiplicity k must be >= 1, got {k}")
        self.cms.update((cls, p, k), delta)
        ks = self.candidates.setdefault((cls, p), set())
        if delta > 0:
            ks.add(k)
        elif self.cms.estimate((cls, p, k)) == 0:
            ks.discard(k)
        if not ks:
            del self.candidates[(cls, p)]

    def max_count(self, cls: str, p: str, default: int = 1) -> int:
        """Return the largest candidate k still estimated > 0 (a collision can keep a deleted k alive)."""
        alive = [k for k in self.candidates.get((cls, p), ()) if self.cms.estimate((cls, p, k)) > 0]
        return max(alive, default=default)

    def retain(self, active: Iterable[Tuple[str, str]]) -> None:
        """Forget the candidates of (cls, p) groups that are no longer active."""
        for group in self.candidates.keys() - set(active):
            del self.candidates[group]

    def state_bytes(self) -> int:
        """Return the counter bytes."""
        return self.cms.state_bytes()

    def metadata_bytes(self) -> int:
        """Return the candidate bytes as held by the driver, like CmHashHLLManager.byte_size.

        Each group counts its UTF-8 key and its Python set with one int object per k.
        """
        return sum(
            sum(4 + len(part.encode()) for part in group) + sys.getsizeof(ks) + sum(map(sys.getsizeof, ks))
            for group, ks in self.candidates.items()
        )


def test_count_min() -> None:
    """Spark-free check of exact estimates, deletions and maxCount."""
    cms = CountMinSketch(1024, 4)
    article, author = "http://example.org/Article", "http://example.org/author"
    alice = (article, author, "Alice", "literal", "xsd:string", None)
    cms.update(alice, 2)
    cms.update((article, author, 1), 3)
    assert cms.estimate(alice) == 2 and cms.estimate((article, author, 1)) == 3
    assert cms.estimate((article, author, "1")) == 0
    cms.update(alice, -2)
    assert cms.estimate(alice) == 0 and cms.total() == 3
    try:
        cms.update(alice, -1)
        raise AssertionError("invalid deletion was accepted")
    except ValueError:
        pass

    mult = MultiplicitySketch(1024, 4)
    mult.update(article, author, "2", 1)
    mult.update(article, author, 1, 2)
    assert mult.max_count(article, author) == 2
    mult.update(article, author, 2, -1)
    assert mult.max_count(article, author) == 1 and mult.candidates[(article, author)] == {1}
    print("[OK] Count-Min self-check passed")


if __name__ == "__main__":
    test_count_min()
