"""Signed Count-Min for strict-turnstile streams of tuple keys."""

import hashlib
import json
from array import array


class CountMinSketch:
    def __init__(self, width: int, depth: int) -> None:
        if width < 1 or depth < 1:
            raise ValueError("Count-Min width and depth must be positive")
        self.width = width
        self.depth = depth
        self._counts = array("q", [0]) * (width * depth)

    def _positions(self, key: tuple):
        # Tuple fields are strings, integers, None, or nested tuples of those types.
        encoded = json.dumps(key, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        for row in range(self.depth):
            digest = hashlib.blake2b(encoded, digest_size=8, person=row.to_bytes(8, "little"))
            column = int.from_bytes(digest.digest(), "little") % self.width
            yield row * self.width + column

    def update(self, key: tuple, delta: int) -> None:
        # Signed linear updates are reversible, including updates to collided cells.
        for position in self._positions(key):
            self._counts[position] += delta

    def estimate(self, key: tuple) -> int:
        return min(self._counts[position] for position in self._positions(key))

    def state_bytes(self) -> int:
        return len(self._counts) * self._counts.itemsize
