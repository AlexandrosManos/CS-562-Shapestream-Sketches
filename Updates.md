# Checkpoint 2 sketch integration

The streaming runner can now select `SketchEngine` with `--engine sketch`. It defaults to `epoch_merge` and also accepts `--deletions cm_hash`.

## What changed

- **Shared Spark deltas.** Each batch compares the touched subjects’ before and after memberships for classes, properties, and resolved value types. This includes subjects affected by an IRI object’s type change. Spark cancels unchanged memberships before hashing subjects and sends compact rank-bin updates to the driver. Raw value frequencies and per-subject property multiplicities are aggregated separately.
- **`epoch_merge`.** Additions go into pending HLLs. Removals mark groups for repair. At epoch end, clean groups merge their pending registers, and Spark rebuilds dirty groups from their current members. Empty groups are retired.
- **`cm_hash`.** A dedicated signed Count-Min sketch tracks counts per group, register, and rank. The engine reconstructs each HLL from the highest estimated occupied rank in each register. Collisions can keep a departed rank visible while the group still has members.
- **Frequency and output handling.** A local signed Count-Min implementation supplies independent sketches for raw value frequencies, property multiplicities, and `cm_hash` deletions. The engine rounds support estimates and caps constraint support at property support and property support at class size. The runner records graph, sketch, and metadata bytes in `run_info.json` alongside total state in MiB.
- **Batch handling.** The engine skips previously processed batch IDs and cleans up old graph files after the Spark delta query finishes. A failed batch requires a fresh engine and stream replay.

## Files changed

| File | Change |
| --- | --- |
| [`kit/engine/sketch_engine.py`](kit/engine/sketch_engine.py) | Replaced the scaffold under `kit/sketch-engine/` with the runner-loadable engine. |
| [`kit/engine/sketch_deltas.py`](kit/engine/sketch_deltas.py), [`kit/engine/memberships.py`](kit/engine/memberships.py) | Added Spark delta aggregation and shared membership and value-type resolution. |
| [`kit/engine/count_min.py`](kit/engine/count_min.py) | Added a reusable signed Count-Min implementation. |
| [`kit/engine/hll_sketches.py`](kit/engine/hll_sketches.py), [`kit/engine/epoch_merge_hll.py`](kit/engine/epoch_merge_hll.py), [`kit/engine/cm_hash_hll.py`](kit/engine/cm_hash_hll.py) | Moved the HLL code and both managers into the engine package. Added grouped rank-bin updates and group metadata accounting. |
| [`kit/engine/spark_state.py`](kit/engine/spark_state.py) | Added `get_active_memberships()` for distributed repair of requested groups. |
| [`kit/engine/contracts.py`](kit/engine/contracts.py), [`kit/engine/streaming_runner.py`](kit/engine/streaming_runner.py) | Defined strategy names and the default, included the strategy in output paths, and exported the state breakdown. |
| [`kit/engine/try_hll.py`](kit/engine/try_hll.py) | Moved the standalone HLL demo with the engine modules. |
| [`kit/tests/test_streaming_runner.py`](kit/tests/test_streaming_runner.py), [`tests/skectch-tests/test_hll_sketches.py`](tests/skectch-tests/test_hll_sketches.py) | Added file-runner integration coverage and a forced Count-Min collision test. Updated imports and strategy naming expectations. |
| [`tasks/MEMBER_4_CHECKPOINT_2.md`](tasks/MEMBER_4_CHECKPOINT_2.md), [`tasks/Task_1_Review.md`](tasks/Task_1_Review.md), [`tasks/Task_2_Review.md`](tasks/Task_2_Review.md), [`tasks/Task_3_Review.md`](tasks/Task_3_Review.md), [`tasks/Task_4.md`](tasks/Task_4.md) | Marked Task 4 complete and updated links and integration notes. |
| `Updates.md` | Added this integration summary. |

## Verification

Both strategies matched the expected class, property, and constraint statistics for all five Checkpoint 2 mock epochs through the file runner in the course’s Spark 4.2.0 container. All 10 file-runner tests and 12 sketch tests passed.
