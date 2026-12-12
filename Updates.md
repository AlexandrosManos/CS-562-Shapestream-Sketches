# Checkpoint 2 sketch integration

The streaming runner can select `SketchEngine` with `--engine sketch`. It defaults to `s1` (`epoch_merge`) and also accepts `--deletions s2` (`cm_hash`). The branch uses the runner from [PR #13](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/pull/13) and SparkState from [PR #12](https://github.com/AlexandrosManos/CS-562-Shapestream-Sketches/pull/12).

## What changed

- **Shared Spark deltas.** Each batch compares the touched subjects’ before and after memberships for classes, properties, and resolved value types. This includes subjects affected by an IRI object’s type change. Spark cancels unchanged memberships before hashing subjects and sends compact rank-bin updates to the driver. Raw value frequencies and per-subject property multiplicities are aggregated separately.
- **`epoch_merge`.** Additions go into pending HLLs. Removals mark groups for repair. At epoch end, clean groups merge their pending registers, and Spark rebuilds dirty groups from their current members. Empty groups are retired.
- **`cm_hash`.** A dedicated signed Count-Min sketch tracks counts per group, register, and rank. The engine reconstructs each HLL from the highest estimated occupied rank in each register. Collisions can keep a departed rank visible while the group still has members.
- **Frequency and output handling.** Member 3's signed Count-Min sketch (`count_min.py`) supplies independent sketches for raw value frequencies, property multiplicities, and `cm_hash` deletions; `MultiplicitySketch` derives `max_count` from the multiplicity sketch. The engine rounds support estimates and caps constraint support at property support and property support at class size. The engine exposes graph, sketch, and metadata bytes through `state_breakdown()`. The PR #13 runner currently writes total state in MiB to `run_info.json`.
- **Batch handling.** The engine skips previously processed batch IDs and cleans up old graph files after the Spark delta query finishes. A failed batch requires a fresh engine and stream replay. Each slice's inputs are materialized once before the delta query; otherwise every branch rescans and broadcasts the `entity_types` buckets at the same time, which ran out of memory on DBLP at 4g. The engine also sets `spark.sql.sources.fileCompressionFactor=10`, because Spark judged the compressed Parquet files small enough to broadcast.

## Known limitation: `cm_hash` saturation

The deletion Count-Min is shared by every (group, register, rank) bin and uses the grid width, so it saturates. On toy (p=12, w=4096), about 19k live bins fill 99% of the counters; on DBLP (1%), 2.84M bins fill all 16,384. Collisions keep departed ranks visible, so supports drift upward after deletions. On DBLP epoch 2, support MAPE is 9.4% for `cm_hash` and 1.1% for `epoch_merge`; maxCount stays exact. The 2.84M candidate bins live in driver Python sets, which `state_mb` now counts (see below). Sizing this sketch independently of the grid width is a team decision.

## Spark-side aggregation (performance)

Profiling DBLP (p=12, w=4096, 4g) showed most of the time in shipping deltas to the driver row by row. Spark now aggregates before the driver sees anything:

- **Value frequencies.** Spark hashes each value key with the same function as `CountMinSketch` (`count_min.cell_indices`, in a pandas UDF) and sums the deltas per counter. The driver applies at most depth x width cell totals with `add_cells` instead of one update per distinct value (2.7M rows in DBLP epoch 0). `SketchEngine.value_cells = False` restores per-key rows for experiments.
- **HLL memberships.** `register_and_rank` gives the same bins with integer operations (3x faster) and runs in a pandas UDF. Each group arrives as one row of packed `register << 6 | rank` bins: s1 gets the highest added rank per register; s2 gets its deletion Count-Min cell totals plus the added and removed bins, and checks removed bins after the batch's cells are in.
- **s1 rebuild.** The three per-kind Spark jobs are one unioned job that returns packed registers per group.
- **s2 statistics.** The HLL rebuild builds each group's JSON key prefix once (`estimate_encoded`), 2.2x faster per candidate.
- **s2 bins materialized once.** s2 reads the per-(group, bin) frame twice (the group rows and the deletion Count-Min cells). Spark did not reuse that shuffle, so the whole membership pipeline ran twice per batch. This is the likely cause of the s2 heap OOM in DBpedia 5% epoch 2 at 4g (not yet rerun on DBpedia). The frame is now persisted and counted once, like the slice inputs, and unpersisted after the delta query. DBLP s2 outputs are unchanged and epoch 0 is about 6 s faster.

DBLP outputs are identical to the previous engine for both strategies in every epoch; toy s1 is identical. On toy s2 a few supports differ by noise (support MAPE 4.57% -> 4.59% in epoch 1), because removed bins are now checked after the whole batch rather than in Spark's row order. Both strategies now also complete DBLP with a 2g driver.

| DBLP latency (s), epochs 0 / 1 / 2 | before | after |
| --- | --- | --- |
| s1 | 77.0 / 26.4 / 29.9 | 34.3 / 23.1 / 24.7 |
| s2 | 98.3 / 23.1 / 18.6 | 49.5 / 18.0 / 15.0 |

The remaining cost is mostly fixed Spark work per epoch (about 8 s graph update and 3.5 s input materialization) and, for s1, the dirty-group rebuild (9-11 s). `scripts_team/profile_sketch_engine.py` measures the phases; `scripts_team/plot_engine_timing.py` draws `results/figures/engine_timing.pdf` from `results/timing/`.

## minCount coverage and s2 driver memory

- **minCount from exact member counts.** `current_stats` used to emit `min_count = 1` whenever the property's HLL estimate equalled the class's. Sets that differ by one entity usually give the same estimate: on DBLP epoch 0, 34,084 of 34,085 articles had `publishedInJournalVolume`, both estimated 34,015, and `to_shacl` exported a false `sh:minCount 1` (4 such properties per epoch). The Spark deltas already give exact `added`/`removed` per group, so both strategies keep an exact member count per class and property group (s2 already had `active_memberships`; s1 now keeps `members`, 8 bytes per group) and emit `min_count = 1` only when count(C, p) == count(C). A covered property then reports the class estimate as its support. `tests/test_min_count_coverage.py` covers the 34,084 / 34,085 case for both strategies.
- **s2 candidate sets at their driver size.** `CmHashHLLManager.byte_size` counted 3 bytes per candidate bin, a packed size the engine does not use. It now counts each group's Python `set` and its int objects (`sys.getsizeof`); `packed_candidate_bytes()` keeps the packed figure for comparison. Collisions keep deleted bins in these sets, so this part grows with deletions.
- **Multiplicity candidates at their driver size.** `MultiplicitySketch.metadata_bytes` now measures its candidate sets the same way (Python `set` plus one int per k) instead of 8 bytes per k. On DBLP this adds about 0.12 MB to `state_mb` for both strategies (s1: 55.95 / 108.65 / 108.71 MB); the table below is from before this change.

| DBLP (p=12, w=4096), epochs 0 / 1 / 2 | before | after |
| --- | --- | --- |
| cardinality accuracy, s1 and s2 | 0.987 / 0.988 / 0.988 | 1.0 / 1.0 / 1.0 |
| false minCount 1, s1 and s2 | 4 / 4 / 4 | 0 / 0 / 0 |
| s1 `state_mb` | 55.8 / 108.5 / 108.6 | 55.8 / 108.5 / 108.6 |
| s2 `state_mb` | 61.0 / 113.6 / 113.7 | 239.4 / 295.6 / 296.1 |

F1, support MAPE and maxCount are unchanged in every epoch for both strategies, and toy has F1 1.0, the same support MAPE as before and cardinality accuracy 1.0. The s2 increase is accounting only: about 180 MB of Python sets that were already on the driver.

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
