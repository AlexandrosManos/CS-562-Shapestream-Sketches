"""Count-Min repair of HLL registers for Variant A1."""

import json
import sys
from dataclasses import dataclass, field

from .hll_sketches import (
    GroupKey, HyperLogLog, decode_bin, encode_bin, group_key_bytes, register_and_rank, validate_precision,
)


# Packed bins are below 2**20, so CPython keeps each candidate as one 28-byte int object.
_INT_BYTES = sys.getsizeof(1 << 20)


@dataclass
class _GroupState:
    active_memberships: int = 0
    candidates: set[int] = field(default_factory=set)  # packed (register, rank) bins


class CmHashHLLManager:
    """Deletion Strategy 2: Count-Min over entity hashes (ephemeral HLL reconstruction)."""

    def __init__(
        self,
        p: int = 10,
        cms_width: int = 1024,
        cms_depth: int = 4,
        *,
        deletion_cms_factory,
    ) -> None:
        """Create a fresh deletion sketch with the supplied width and depth.

        The factory takes (width, depth) and returns a signed Count-Min sketch
        providing update(key, delta), estimate(key), and state_bytes().
        """
        validate_precision(p)
        self.p = p
        self.deletion_cms = deletion_cms_factory(cms_width, cms_depth)
        self._groups: dict[GroupKey, _GroupState] = {}

    def add_item(self, key: GroupKey, item: str) -> None:
        """Record one subject entering the group identified by key."""
        self.add_bin(key, *register_and_rank(item, self.p), count=1)

    def add_bin(self, key: GroupKey, register_index: int, rank: int, count: int) -> None:
        rank_bin = (key, register_index, rank)
        self.deletion_cms.update(rank_bin, count)

        group = self._groups.get(key)
        if group is None:
            group = self._groups[key] = _GroupState()
        group.active_memberships += count
        group.candidates.add(encode_bin(register_index, rank))

    def delete_item(self, key: GroupKey, item: str) -> None:
        """Record one active subject leaving the group identified by key."""
        self.delete_bin(key, *register_and_rank(item, self.p), count=1)

    def delete_bin(self, key: GroupKey, register_index: int, rank: int, count: int) -> None:
        group = self._groups[key]
        rank_bin = (key, register_index, rank)

        # A linear update subtracts one from every row for this bin.
        group_is_empty = group.active_memberships == count
        bin_will_be_zero = not group_is_empty and self.deletion_cms.estimate(rank_bin) == count
        self.deletion_cms.update(rank_bin, -count)

        if group_is_empty:
            del self._groups[key]
            return

        group.active_memberships -= count
        if bin_will_be_zero:
            group.candidates.discard(encode_bin(register_index, rank))

    def apply_group(self, key: GroupKey, added: int, removed: int, bins_added, bins_removed) -> None:
        """Apply one group's batch from Spark; its deletion_cms cells must already be added."""
        group = self._groups.get(key)
        if group is None:
            if removed:
                raise KeyError(key)
            group = self._groups[key] = _GroupState()
        group.active_memberships += added - removed
        if group.active_memberships < 0:
            raise ValueError(f"Group {key!r} lost more members than it had")
        if not group.active_memberships:
            del self._groups[key]
            return
        group.candidates.update(bins_added)
        estimate = self._bin_estimator(key)
        for packed in bins_removed:
            if packed in group.candidates and estimate(packed) == 0:
                group.candidates.discard(packed)

    def _bin_estimator(self, key: GroupKey):
        """deletion_cms.estimate((key, register, rank)) for packed bins, with the key's JSON built once."""
        prefix = json.dumps((key,), separators=(",", ":"))[:-1]
        estimate = self.deletion_cms.estimate_encoded

        def bin_estimate(packed: int) -> int:
            register_index, rank = decode_bin(packed)
            return estimate(f"{prefix},{register_index},{rank}]".encode())

        return bin_estimate

    def keys(self) -> set[GroupKey]:
        return set(self._groups)

    def memberships(self, key: GroupKey) -> int:
        group = self._groups.get(key)
        return group.active_memberships if group is not None else 0

    def reconstruct_hll(self, key: GroupKey) -> HyperLogLog:
        """Build a fresh HLL from the highest estimated occupied rank per register."""
        hll = HyperLogLog(self.p)
        group = self._groups.get(key)
        if group is None:
            return hll

        estimate = self._bin_estimator(key)
        for packed in group.candidates:
            register_index, rank = decode_bin(packed)
            if rank <= hll.registers[register_index]:
                continue
            if estimate(packed) > 0:
                hll.registers[register_index] = rank
        return hll

    def estimate(self, key: GroupKey) -> float:
        """Estimate the group's distinct subjects from the reconstructed registers."""
        return self.reconstruct_hll(key).count()

    def byte_size(self) -> int:
        """Return group metadata bytes as held by the driver. Count the CMS arrays separately."""
        # Each group has a UTF-8 key and an 8-byte membership count. Candidates are measured as
        # the Python set and its int objects: collisions keep deleted bins there, so this grows.
        return sum(
            group_key_bytes(key) + 8 + self.candidate_bytes(group.candidates)
            for key, group in self._groups.items()
        )

    def packed_candidate_bytes(self) -> int:
        """Candidate bytes if each were packed into 3 bytes (2 for the register, 1 for the rank)."""
        return 3 * sum(len(group.candidates) for group in self._groups.values())

    @staticmethod
    def candidate_bytes(candidates: set[int]) -> int:
        return sys.getsizeof(candidates) + _INT_BYTES * len(candidates)
