"""Per-epoch HLL merges and whole-group rebuilds for Variant A1."""

from collections.abc import Callable

from .hll_sketches import RANK_BITS, GroupKey, HyperLogLog, group_key_bytes, register_and_rank, validate_precision


class EpochMergeHLLManager:
    """Deletion Strategy 1: Per-epoch HLL merge with dirty-key rebuilds."""

    def __init__(self, p: int = 10) -> None:
        validate_precision(p)
        self.p = p
        self.saved_hlls = {}
        self.pending_hlls: dict[GroupKey, HyperLogLog] = {}
        self.dirty_keys = set()
        # Exact member counts of class and property groups, from Spark's exact deltas; they verify minCount.
        self.members: dict[GroupKey, int] = {}

    def count_members(self, key: GroupKey, delta: int) -> None:
        count = self.members.get(key, 0) + delta
        if count < 0:
            raise ValueError(f"Group {key!r} lost more members than it had")
        if count:
            self.members[key] = count
        else:
            self.members.pop(key, None)

    def memberships(self, key: GroupKey) -> int:
        return self.members.get(key, 0)

    def add_item(self, key: GroupKey, item: str) -> None:
        self.add_bin(key, *register_and_rank(item, self.p))

    def add_bin(self, key: GroupKey, register: int, rank: int) -> None:
        if key == "":
            raise ValueError("Key must not be empty")

        if key not in self.pending_hlls:
            self.pending_hlls[key] = HyperLogLog(self.p)

        registers = self.pending_hlls[key].registers
        registers[register] = max(registers[register], rank)

    def add_bins(self, key: GroupKey, packed_bins) -> None:
        """Merge packed (register, rank) bins from Spark into the open epoch's HLL of key."""
        if key not in self.pending_hlls:
            self.pending_hlls[key] = HyperLogLog(self.p)
        registers = self.pending_hlls[key].registers
        mask = (1 << RANK_BITS) - 1
        for packed in packed_bins:
            register, rank = packed >> RANK_BITS, packed & mask
            if rank > registers[register]:
                registers[register] = rank

    def mark_dirty(self, key: GroupKey) -> None:
        self.dirty_keys.add(key)

    def end_epoch_cleanup(self, rebuild_fn: Callable[[GroupKey], HyperLogLog]) -> None:
        """Save the checkpoint sketches and reset the open epoch."""
        # Prepare all rebuilds first so a callback failure leaves the epoch retryable.
        rebuilt_hlls = {}
        for key in self.dirty_keys:
            rebuilt_hll = rebuild_fn(key)
            if not isinstance(rebuilt_hll, HyperLogLog):
                raise TypeError(f"Expected a HyperLogLog for {key!r}")
            if rebuilt_hll.p != self.p:
                raise ValueError(f"Expected HLL precision {self.p} for {key!r}")
            rebuilt_hlls[key] = rebuilt_hll

        for key, pending_hll in self.pending_hlls.items():
            if key in self.dirty_keys:
                continue

            saved_hll = self.saved_hlls.get(key)
            if saved_hll is None:
                self.saved_hlls[key] = pending_hll
            else:
                saved_hll.merge(pending_hll)

        self.saved_hlls.update(rebuilt_hlls)
        self.pending_hlls.clear()
        self.dirty_keys.clear()

    def keys(self) -> set[GroupKey]:
        return self.saved_hlls.keys() | self.pending_hlls.keys()

    def metadata_bytes(self) -> int:
        # Count each logical key once, one dirty flag per dirty key and an 8-byte member count.
        keys = self.keys() | self.dirty_keys | self.members.keys()
        return sum(group_key_bytes(key) for key in keys) + len(self.dirty_keys) + 8 * len(self.members)

    def estimate(self, key: GroupKey) -> float:
        """Estimate the saved and pending union, provisional for dirty keys."""
        saved_hll = self.saved_hlls.get(key)
        pending_hll = self.pending_hlls.get(key)

        if saved_hll is None:
            return pending_hll.count() if pending_hll is not None else 0.0
        if pending_hll is None:
            return saved_hll.count()

        combined_hll = HyperLogLog(self.p)
        combined_hll.registers[:] = saved_hll.registers
        combined_hll.merge(pending_hll)
        return combined_hll.count()

    def byte_size(self) -> int:
        """Return the register payload bytes retained by the manager."""
        saved_bytes = sum(hll.byte_size() for hll in self.saved_hlls.values())
        pending_bytes = sum(hll.byte_size() for hll in self.pending_hlls.values())
        return saved_bytes + pending_bytes
