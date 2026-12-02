# Module Contracts & Mock Walkthrough — Checkpoint 2 (Team A1 — Sketches)

**Status: proposed team contract, not implemented or approved yet.** Extends the CP1 `examples_contract/README.md` and keeps the existing member split in `TEAM_SPLIT.md`. Based on the existing `contracts.py`, `streaming_runner.py` and the Variant A1 requirements in Section 3 of the assignment.

## Mock Walkthrough (Epochs 0, 1, and 2)

Reuse the CP1 files `1_stream_events_epoch*.jsonl`, `2_touched_slices_epoch*.json` and `3_expected_stats_epoch*.json` unchanged. The new `4_sketch_deltas_epoch*.json` files show the exact logical updates to feed to the sketches (one micro-batch per epoch for this mock). They are not approximate predictions.

- **Epoch 0 (Initial load):** add `paper0` and `paper1` to Article; add `s2` to Untyped. `paper1` has two author values, but contributes once to the author property and string constraint supports. Both venue objects are untyped IRIs.
- **Epoch 1 (Hard Cases 1 & 2, also an object type change):** remove Bob from `paper1` (author multiplicity 2 -> 1, author support unchanged); move `s2` from Untyped to Article; add `v1` to Journal and move `paper1`'s venue constraint from IRI to Journal. `paper0` remains untouched.
- **Epoch 2 (Isolated Hard Case 3):** add `v0` to Conference. Reverse lookup includes `paper0`, which loses the IRI venue membership and gains Conference. Its class, property memberships and value frequencies are unchanged.

## Critical Contract Rules

1. **Streaming & engine compatibility — Members 1 and 4.** Keep `EVENT_SCHEMA`, file/Kafka sources, seq ordering, globally increasing batch IDs, and all-partition Kafka checkpoint barriers unchanged. The runner already passes `state_dir`, `hll_p`, `cm_width`, `cm_depth`, `deletions` to the selected sketch engine. Proposed strategy names: `epoch_merge` and `cm_hash` (agree before coding). Grid: `hll_p` in {10,12,14}, `cm_width` in {1024,4096,16384}, `cm_depth=4`. `on_epoch_end(k)` must finish any required sketch repair before `current_stats()`; no next-epoch events may leak into the output.

2. **Distributed graph state — Member 2.** Keep `SparkState.apply_batch(batch_df) -> (before_slice, after_slice)` and the existing `TouchedSlice` schemas. Direct and reverse-lookup subjects must be included, as in CP1. Preserve all active values for touched subjects and active object types needed for their resolution. Never collect the entire KG or all membership rows to the driver. Before/after backing files must survive every consumer's Spark actions; call `cleanup()` only afterwards. Delta storage/compaction can remain internal. The initial proposed version reuses the graph state; any reduction in state requires proving that membership changes and repairs still work. Do not promise memory savings in advance.

3. **Membership deltas — Members 3 and 4.** Derive distinct rows from each slice. For each membership family, emit `after - before` as +1 and `before - after` as -1 (set differences). Unchanged memberships emit no update. In particular, never subtract all before memberships then add all after memberships to a deletion-sensitive HLL. An existing property with two values losing one remains a member. Resolve multi-class subjects and multi-class IRI objects, Untyped, IRI, BNode, and literal datatypes using CP1 semantics. Use full triple identity and null-safe comparisons. Retries must not double-apply updates. These logical delta DataFrames are transient; no persistent exact membership table is required by this contract unless a strategy explicitly needs one.

4. **Value frequencies & cardinalities — Member 3.** Provide a reusable signed Count-Min Sketch with `update(key, delta)`, `estimate(key)` and `state_bytes()` (proposed API). Use stable, consistent hashing and unambiguous key encoding. For valid signed updates, use ordinary linear updates on all depth rows; do not assume decrementing conservative updates is a correct inverse. The proposed frequency keys are (a) `(C,p,o,okind,dt,lang)` for actual value frequency across subjects of C, and (b) `(C,p,k)` for multiplicity frequency (number of subjects having exactly k distinct values). Keep the key families logically separate; the team must agree whether to use separate CMS arrays or one namespaced array, and account for their total size. The latter family supports approximate max_count via candidate positive k values; CMS does not enumerate keys and collisions can leave false positives, so track candidate k values and document the pruning/estimation policy. Do not infer max_count from raw value frequencies. `min_count` retains the kit's 0/1 meaning; agree how estimated support and class size are compared (or retain a documented exact auxiliary for this bound). Any exact auxiliary, candidate registry, or overflow handling counts toward state. No requirement to make approximate cardinality bounds exact.

5. **HLL & deletion strategies — Member 4, with Members 2 and 3.** One logical sketch per class, property and constraint key; hash the subject ID, not the object or an aggregated count. Each strategy consumes the same membership deltas. Stable hash functions/seed and precision must be consistent across updates and merges. Standard HLL is insert-only. Both selected strategies must react to removals; their accuracy is evaluated against the current active graph, not historical union.
   - `epoch_merge`: proposed insertion-epoch cohorts, with a distributed mapping from active `(statistical key, s)` to cohort. On deletion mark the owning cohort dirty, remove the membership from its backing state, rebuild that cohort from its remaining active members before merging. Do not merge old insert-only cohorts as if deletion were supported. On reinsertion assign a new cohort. Count all cohort sketches, index/backing state and rebuild cost. Member 2 and Member 4 must agree on storage/rebuild APIs; this is a candidate design, not an existing API.
   - `cm_hash`: proposed counter-based HLL repair. Member 3 provides signed CMS primitives; Member 4 decides the exact repair algorithm. One concrete option: derive `(register, rank)` from a subject hash, track signed counts for `(statistical key, register, rank)` in CMS, and estimate the largest remaining rank using positive-frequency candidate ranks. Candidate rank metadata is needed because CMS cannot enumerate keys, and collisions can retain phantom maxima. This is a hash-derived rank-frequency variant of the entity-hash strategy; approve its interpretation before implementing. If using CMS keyed by full entity hash instead, specify how candidate active IDs/ranks are found without an unaccounted exact set. Neither approach automatically yields exact distinct counts. Report the bias, residual errors, and auxiliary state. Do not claim ordinary HLL merge or ordinary CMS alone supports deletion-correct distinct counting.
   - Optional probabilistic rank reconstruction is **out of scope for the initial contract**; may be tested later as a third strategy.

6. **Output and state accounting — all members.** Preserve `StatsTuple` and `write_stats` JSON schema, including `epoch<k>.json` and `run_info.json`. Estimate nonnegative finite supports; agree on consistent handling of missing keys, rounding and support bounds (constraint <= property <= class) before integration. Keep `min_count` and `max_count` integers with valid bounds. Never use gold statistics as engine input. Include graph files, live deltas, reverse indexes, sketch arrays, cohort/backing state, candidate metadata and other persistent helper state in `state_mb()` without double counting. Count on-disk state and driver state as the same logical-state metric used by CP1, not peak process RAM. Account for Python/container overhead consistently. Log any temporary reconstruction overhead separately if measured. Keep `ExactEngine` unchanged as the baseline and `kit/shapestream/` untouched.

## Which file is your Input / Output?

| Member | Module | Input | Expected output |
|---|---|---|---|
| **1** | `streaming_runner.py` | Original stream + sketch configuration | Calls selected engine through `BaseEngine`; epoch JSON + `run_info.json` |
| **2** | `spark_state.py` | `batch_df` | Existing `(before_slice, after_slice)`; distributed repair access if approved; graph state bytes |
| **3** | `exact_agg.py`, `count_min.py` | Before/after slices; signed frequency keys/deltas | Shared slice-to-delta semantics (coordinate helper location with M4); CMS updates/estimates and bytes |
| **4** | `hll_sketches.py`, `sketch_engine.py` | Runner configuration, M2 slices, M3 CMS and delta semantics | HLL updates, deletion repair, `StatsTuple`, total state MB; common engine interface |
| **5** | `tests/test_hard_cases.py`, `run_experiments.py`, `scripts_team/plots.py` | Existing mock/gold files + new delta fixtures + engine configs | Exact delta checks, approximate accuracy metrics, 3-run means, results CSV and plots |

## Shared Spark Schemas (`kit/engine/contracts.py`)

### Existing schemas — unchanged

`TouchedSlice` consists of:

- `types_df`: `(s: string, cls: string)`
- `data_df`: `(s: string, p: string, o: string, okind: string, dt: string?, lang: string?)`
- `obj_types_df`: `(o: string, cls: string)`

### Proposed sketch delta schemas (transient DataFrames)

| Name | Columns | Semantics |
|---|---|---|
| `class_membership_deltas` | `cls, s, delta` | Subject enters/leaves class |
| `property_membership_deltas` | `cls, p, s, delta` | Subject gains/loses last/first property membership |
| `constraint_membership_deltas` | `cls, p, vtype, s, delta` | Subject enters/leaves resolved value-type membership |
| `multiplicity_deltas` | `cls, p, k, delta` | Signed change in number of subjects with exactly k values |
| `value_frequency_deltas` | `cls, p, o, okind, dt, lang, delta` | Signed change in frequency of this RDF value among class subjects |

All identifiers are strings; `dt`/`lang` nullable; `k` positive integer; `delta` signed long, nonzero. Membership rows have delta ±1; frequency rows may aggregate larger changes. No duplicate keys after aggregation (membership keys include `s`). `delta=0` rows omitted. No k=0 histogram bin. A value-type change alone does not change raw value identity. These schemas define a logical boundary: Members 3/4 can fuse transformations and sketch updates in Spark rather than materialize five separate actions. M2 does not have to change `TouchedSlice` or implement sketch algorithms.

### Common engine interface — unchanged

- `process_batch(batch_df, batch_id) -> None`
- `on_epoch_end(epoch) -> None`
- `current_stats() -> (classes, properties, constraints)`
- `state_mb() -> float`

Sketch constructor parameters match those already passed by the runner: `spark, state_dir, hll_p, cm_width, cm_depth, deletions`. Final defaults/strategy names to be approved. Reject or normalize unsupported configurations consistently. Failed batches must not be reported as successfully applied; follow CP1 replay/fail-stop semantics unless a recovery contract is explicitly added.

## Verification & experiments

- Verify exact delta fixtures before sketch testing: epoch 1 author multiplicity bin 2 loses one subject, bin 1 gains one; author support and string constraint support do not change. Epoch 2 changes only class and constraint memberships. Replaying all delta files into exact counters must reconstruct the original gold statistics.
- Verify HLL duplicate inserts, merge compatibility, deletion of a last member, tied maximum ranks, repeated deletion/reinsertion, and object type changes. Verify CMS signed updates/collisions, candidate handling, and empty groups. Approximate statistics need not equal gold bit-for-bit; compare against original gold with deterministic seeds and report errors. Tiny mock counts may be rounded correctly but are not a proof of accuracy.
- Run both strategies on the 3 x 3 precision/width grid, three runs per configuration (54 sketch runs per dataset if testing both on all grid points). Log configurations, seeds, machine and Spark settings; same machine for exact/variant. Kafka at rate 0 for timing; file is enough for accuracy per Section 5. Append through the existing evaluator to `results/results_A.csv`. Plot F1 at sigma=10/tau=0.1 per epoch, support MAPE vs state MB, and per-epoch latency versus ExactEngine and batch re-extraction. Quantify deletion-related error growth. The mock files are for contracts, not benchmark results.

## Decisions to approve before implementation

- M1/M4/M5: strategy identifiers, default and experiment naming.
- M2/M4: cohort backing storage and repair access; retained graph state and safe cleanup; no hidden full-graph replay.
- M3/M4: shared delta helper ownership/location; CMS key families, signed update policy, candidate tracking and cardinality estimation; whether hash-derived rank counters satisfy the agreed second strategy.
- M2/M3/M4/M5: estimate normalization, reproducible hashing, total state accounting and validation tolerances.

The contracts above are proposals, not claims that the current ZIP implements CP2. The original CP1 fixtures are preserved and the new mock deltas are exact semantic expectations only.
