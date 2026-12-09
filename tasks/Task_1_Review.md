# Member 4 · Checkpoint 2 · Task 1 Review

**Status — Complete.** The standalone HyperLogLog counter is implemented and verified for experiment precisions `10`, `12`, and `14`. Use this report as the handoff for the remaining [Checkpoint 2 tasks](MEMBER_4_CHECKPOINT_2.md).

## What was implemented

The [callable counter](../kit/engine/hll_sketches.py) estimates the number of distinct subject IDs in one class, class/property, or class/property/value-type group. For example, a paper with three authors contributes the same paper ID each time to the sketch for “papers with an author.”

| Method | Behavior |
| --- | --- |
| `__init__(p=10)` | Accepts integer precisions `10`, `12`, and `14`. Allocates `m = 2 ** p` zero-filled one-byte registers. |
| `add(item)` | Hashes the UTF-8 subject ID with BLAKE2b configured for an 8-byte digest. The first `p` bits, read most significant bit first within each byte, select the register. The rank is one plus the number of leading zeros in the suffix, including the all-zero case. The register keeps the larger of its previous value and the new rank. |
| `merge(other)` | Updates the left sketch with the maximum rank at each register index. The right sketch retains its values. A precision mismatch raises `ValueError` before any updates. |
| `count()` | Computes the raw HyperLogLog estimate, applies Linear Counting in the small range when empty registers remain, and applies the large-range correction for a 64-bit hash space. Returns `math.inf` when the raw estimate reaches or exceeds that space. |
| `byte_size()` | Returns the register payload size in bytes. At `p = 10, 12, 14`, the sizes are 1,024, 4,096, and 16,384 bytes. |
| `to_bytes()` and `from_bytes()` | The first byte stores `p`. The following `2 ** p` bytes store the registers in index order. The reader restores a mutable register array and rejects missing headers, unsupported precisions, incorrect lengths, and impossible ranks. |

## Verification

Run the [full example](../kit/engine/try_hll.py) from the course folder:

```powershell
python -B .\ShapeStream\kit\engine\try_hll.py
```

The default run at `p = 10` adds two batches containing repeated and overlapping IDs. It estimates **3.0044** for **3 distinct subjects**, saves **1,025 bytes** including the header, and restores the same estimate and identical registers.

Focused checks also verified:

- Empty sketches return `0.0`, and adding the same ID repeatedly leaves the estimate unchanged after the first insertion.
- A sequence of ranks `3, 5, 3` updates the same register to `3, 5, 5`. Merge handles the last register and rejects unequal precisions before mutation.
- Estimation and serialization were exercised at all three precisions. Restored sketches still accept inserts. Malformed payloads and register ranks above the maximum are rejected.
- Synthetic register values exercised the large-range correction and saturation.

## Handoff

Carry the same subject-ID hash, bit order, and rank convention into both deletion strategies. Tasks 2–5 cover deletion handling, Spark and `SketchEngine` integration, and the worked-epoch comparison. [Checkpoint 2 task list](MEMBER_4_CHECKPOINT_2.md)
