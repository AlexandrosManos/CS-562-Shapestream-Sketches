# Checkpoint 2 sketch integration

The streaming runner can select `SketchEngine` with `--engine sketch`. It defaults to `s1` (`epoch_merge`) and also accepts `--deletions s2` (`cm_hash`). The branch uses the runner from [PR #13](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/pull/13) and SparkState from [PR #12](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/pull/12).

## What changed

- **Shared Spark deltas.** Each batch compares the touched subjects’ before and after memberships for classes, properties, and resolved value types. This includes subjects affected by an IRI object’s type change. Spark cancels unchanged memberships before hashing subjects and sends compact rank-bin updates to the driver. Raw value frequencies and per-subject property multiplicities are aggregated separately.
- **`epoch_merge`.** Additions go into pending HLLs. Removals mark groups for repair. At epoch end, clean groups merge their pending registers, and Spark rebuilds dirty groups from their current members. Empty groups are retired.
- **`cm_hash`.** A dedicated signed Count-Min sketch tracks counts per group, register, and rank. The engine reconstructs each HLL from the highest estimated occupied rank in each register. Collisions can keep a departed rank visible while the group still has members.
- **Frequency and output handling.** Member 3's signed Count-Min sketch (`count_min.py`) supplies independent sketches for raw value frequencies, property multiplicities, and `cm_hash` deletions; `MultiplicitySketch` derives `max_count` from the multiplicity sketch. The engine rounds support estimates and caps constraint support at property support and property support at class size. The engine exposes graph, sketch, and metadata bytes through `state_breakdown()`. The PR #13 runner currently writes total state in MiB to `run_info.json`.
- **Batch handling.** The engine skips previously processed batch IDs and cleans up old graph files after the Spark delta query finishes. A failed batch requires a fresh engine and stream replay. Each slice's inputs are materialized once before the delta query; otherwise every branch rescans and broadcasts the `entity_types` buckets at the same time, which ran out of memory on DBLP at 4g. The engine also sets `spark.sql.sources.fileCompressionFactor=10`, because Spark judged the compressed Parquet files small enough to broadcast.

## Known limitation: `cm_hash` saturation

The deletion Count-Min is shared by every (group, register, rank) bin and uses the grid width, so it saturates. On toy (p=12, w=4096), about 19k live bins fill 99% of the counters; on DBLP (1%), 2.84M bins fill all 16,384. Collisions keep departed ranks visible, so supports drift upward after deletions and minCount false positives appear. On DBLP epoch 2, support MAPE is 9.4% for `cm_hash` and 1.1% for `epoch_merge`; maxCount stays exact. The 2.84M candidate bins also live in driver Python sets, so real driver memory is higher than the reported `state_mb`. Sizing this sketch independently of the grid width is a team decision.

## Files changed

| File | Change |
| --- | --- |
| [`kit/engine/sketch_engine.py`](kit/engine/sketch_engine.py) | Replaced the scaffold under `kit/sketch-engine/` with the runner-loadable engine. |
| [`kit/engine/sketch_deltas.py`](kit/engine/sketch_deltas.py), [`kit/engine/memberships.py`](kit/engine/memberships.py) | Added Spark delta aggregation and shared membership and value-type resolution. |
| [`kit/engine/count_min.py`](kit/engine/count_min.py) | Member 3's signed Count-Min sketch and the `MultiplicitySketch` used for `max_count`. |
| [`kit/engine/hll_sketches.py`](kit/engine/hll_sketches.py), [`kit/engine/epoch_merge_hll.py`](kit/engine/epoch_merge_hll.py), [`kit/engine/cm_hash_hll.py`](kit/engine/cm_hash_hll.py) | Moved the HLL code and both managers into the engine package. Added grouped rank-bin updates and group metadata accounting. |
| [`kit/engine/spark_state.py`](kit/engine/spark_state.py) | Uses the PR #12 version, including `get_active_memberships()` for distributed repair. |
| [`kit/engine/contracts.py`](kit/engine/contracts.py), [`kit/engine/streaming_runner.py`](kit/engine/streaming_runner.py) | The engine retains its internal strategy names. The PR #13 runner uses `s1` and `s2` in grid configuration names. |
| [`kit/engine/try_hll.py`](kit/engine/try_hll.py) | Moved the standalone HLL demo with the engine modules. |
| `Updates.md` | Added this integration summary. |

## Verification

Before adopting the runner and SparkState from PRs #13 and #12, both strategies matched the expected class, property, and constraint statistics for all five Checkpoint 2 mock epochs in the course’s Spark 4.2.0 container. That checkout passed 10 file-runner tests and 12 sketch tests.
