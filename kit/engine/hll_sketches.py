"""Shared HyperLogLog counter for Variant A1 (Member 4).

Both deletion strategies use the same hashing, precision, and register rules.
"""

from __future__ import annotations

import hashlib
import math

_HASH_DIGEST_BYTES = 8
GroupKey = str | tuple[str, ...]


def group_key_bytes(key: GroupKey) -> int:
    if isinstance(key, str):
        return len(key.encode("utf-8"))
    return sum(4 + len(part.encode("utf-8")) for part in key)


def validate_precision(p: int) -> None:
    if isinstance(p, bool) or not isinstance(p, int):
        raise TypeError("p must be an integer")

    if p not in (10, 12, 14):
        raise ValueError("Out of Bounds! p range: {10,12,14}")


def _hash_bits(item: str) -> str:
    item_bytes = item.encode("utf-8")
    hash_bytes = hashlib.blake2b(item_bytes, digest_size=_HASH_DIGEST_BYTES).digest()
    hash_bits = ""
    for byte in hash_bytes:
        hash_bits += format(byte, "08b")
    return hash_bits


def register_and_rank(item: str, p: int) -> tuple[int, int]:
    """Map a subject to its HLL register and rank using validated precision p."""
    # Same bits as _hash_bits, read as one integer: the first p bits pick the register.
    value = int.from_bytes(hashlib.blake2b(item.encode("utf-8"), digest_size=_HASH_DIGEST_BYTES).digest(), "big")
    rest = 8 * _HASH_DIGEST_BYTES - p
    return value >> rest, rest - (value & ((1 << rest) - 1)).bit_length() + 1


# A (register, rank) bin packed in one int: the rank (at most 55 at p=10) takes the low 6 bits.
RANK_BITS = 6


def encode_bin(register: int, rank: int) -> int:
    return register << RANK_BITS | rank


def decode_bin(packed: int) -> tuple[int, int]:
    return packed >> RANK_BITS, packed & ((1 << RANK_BITS) - 1)


class HyperLogLog:
    """Dense HyperLogLog sketch with precision p in {10, 12, 14}."""

    def __init__(self, p: int = 10) -> None:
        validate_precision(p)
        self.p = p
        m = 2**p
        self.m = m
        self.registers = bytearray(self.m)

    def break_string_to_hash(self, item: str) -> str:
        return _hash_bits(item)

    def add(self, item: str) -> None:
        register_index, rank = register_and_rank(item, self.p)
        curr_max_in_register = self.registers[register_index]
        if curr_max_in_register < rank:
            self.registers[register_index] = rank

    def merge(self, other: HyperLogLog) -> None:
        if self.p != other.p:
            raise ValueError("Both HyperLogLog counters must contain same p value")

        for i in range(self.m):
            self.registers[i] = max(self.registers[i], other.registers[i])

    def count(self) -> float:
        """Estimate the number of distinct subjects added to the sketch."""
        register_sum = 0.0
        empty_registers = 0
        for rank in self.registers:
            register_sum += 2.0 ** (-rank)
            if rank == 0:
                empty_registers += 1

        m = self.m
        alpha_m = 0.7213 / (1 + 1.079 / m)
        raw_estimate = alpha_m * m**2 / register_sum

        # With few subjects, the fraction of untouched registers is more informative.
        if raw_estimate <= 2.5 * m and empty_registers > 0:
            return m * math.log(m / empty_registers)

        # Correct for collisions as the estimate approaches the hash space.
        hash_space = 2 ** (8 * _HASH_DIGEST_BYTES)
        if raw_estimate >= hash_space:
            return math.inf
        if raw_estimate > hash_space / 30:
            return -hash_space * math.log1p(-raw_estimate / hash_space)

        return raw_estimate

    def byte_size(self) -> int:
        return len(self.registers)

    def to_bytes(self) -> bytes:
        """Store the precision in the first byte, followed by one byte per register."""
        precision_byte = bytes([self.p])
        register_bytes = bytes(self.registers)
        return precision_byte + register_bytes

    @classmethod
    def from_bytes(cls, data: bytes) -> HyperLogLog:
        """Restore a sketch from a precision byte followed by its registers."""
        if not data:
            raise ValueError("Missing HyperLogLog precision byte")

        precision = data[0]
        sketch = cls(precision)
        register_bytes = data[1:]
        if len(register_bytes) != sketch.m:
            raise ValueError(f"Expected {sketch.m} register bytes, got {len(register_bytes)}")

        # An all-zero hash suffix produces the largest valid rank.
        max_rank = 8 * _HASH_DIGEST_BYTES - precision + 1
        if max(register_bytes) > max_rank:
            raise ValueError(f"HyperLogLog register rank must be at most {max_rank}")

        sketch.registers[:] = register_bytes
        return sketch
