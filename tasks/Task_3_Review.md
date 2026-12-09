# Member 4 · Checkpoint 2 · Task 3 Review

**Status — Complete.** The standalone `cm_hash` manager accepts signed membership changes and reconstructs an HLL for each requested group. Wiring the manager to the project's signed Count-Min implementation and live stream belongs to [Task 4](MEMBER_4_CHECKPOINT_2.md#tasks).

## What was implemented

[`CmHashHLLManager`](../kit/engine/cm_hash_hll.py#L14) uses the same subject-to-register-and-rank mapping as the HLL counter. It takes a factory that creates a dedicated signed Count-Min sketch with `update(key, delta)`, `estimate(key)`, and `state_bytes()`.

| Method | Behavior |
| --- | --- |
| `add_item(key, item)` | Adds one to the Count-Min bin for `(group, register, rank)`, increments the group's active membership total, and records the register and rank as a candidate. |
| `delete_item(key, item)` | Subtracts one from the same bin. Removes the candidate if its estimate was one before the decrement, or removes all of the group's metadata if its last member left. The caller supplies valid membership changes. |
| `reconstruct_hll(key)` and `estimate(key)` | Build a fresh HLL using the highest candidate rank with a positive estimate at each register. Empty and unknown groups return an empty sketch and estimate zero. |
| `byte_size()` | Reports logical bytes for retained group keys, membership totals, and rank candidates. Count the deletion Count-Min arrays separately through `state_bytes()`. |

Count-Min collisions can keep a departed rank's estimated frequency above zero while its group still has active members. Such a rank can remain in the candidate set and affect the reconstructed HLL. The exact per-group membership total lets the manager discard the whole group when its last member leaves. [Count-Min paper](https://people.cs.umass.edu/~mcgregor/711S18/countmin.pdf)

## Verification

All 11 tests in the [HLL suite](../tests/skectch-tests/test_hll_sketches.py) passed. The Task 3 test uses a collision-free stand-in for the signed Count-Min interface. It checks that a tied maximum survives one deletion, the register drops to the next rank after the last maximum is removed, an emptied group can be recreated, and the same subject in a different group remains unaffected. It also checks that reconstruction returns a fresh sketch and that empty groups release their metadata.

## Handoff

Use the signed deletion sketch with distinct membership entries and removals. When integrating it with the stream, verify behavior with the real Count-Min implementation, including collisions, and account for the deletion sketch and retained group metadata once each.
