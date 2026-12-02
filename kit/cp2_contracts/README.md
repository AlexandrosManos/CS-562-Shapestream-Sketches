# Module Contracts & Mock Walkthrough — Checkpoint 2 (Team A1 — Sketches)

**Status: revised proposal for team review (v2).** Extends [CP1 contracts](../examples_contract/README.md) and keeps the existing member split. Based on Section 3 (A1) of the assignment. No engine implementation changes are included in this contract.

## Mock Walkthrough (Epochs 0–4)

For epochs 0–2, reuse `../examples_contract/1_stream_events_epoch*.jsonl`, `2_touched_slices_epoch*.json`, and `3_expected_stats_epoch*.json` directly; do not copy them. This directory contains only the new `4_sketch_deltas_epoch*.json` for those epochs and new, non-duplicate fixtures for epochs 3–4. Each mock epoch represents one micro-batch. Delta fixtures are exact logical updates; expected statistics are exact gold, not promised sketch predictions.

- **Epoch 0:** load two Articles, `paper0` and `paper1`, and Untyped `s2`. `paper1` has two author values but contributes one author membership. Both venue objects are untyped IRIs.
- **Epoch 1:** delete Bob from `paper1` (max author count 2 → 1; author support unchanged); type `s2` as Article and `v1` as Journal; the latter changes `paper1`'s venue constraint. `paper0` is untouched.
- **Epoch 2:** type `v0` as Conference. Reverse lookup touches `paper0` even though it has no direct event. Its venue constraint changes from IRI to Conference, without changing its property membership or raw value frequency.
- **Epoch 3:** remove Alice (last author) from `paper1`, which remains an Article; remove `s2`'s Article type (it becomes Untyped); remove `v0`'s Conference type (its referencing venue becomes untyped); add Review as a second class of `paper0` (its active properties now contribute to both classes).
- **Epoch 4:** reinsert Alice, the Article type of `s2`, and the Conference type of `v0`; remove Review from `paper0`. Reinserted memberships must return exactly once, with no stale or double-counted epoch contribution.

## Critical Contract Rules

1. **Streaming — Members 1 and 4.** Keep the CP1 event schema, seq ordering, globally increasing batch IDs, file/Kafka sources and all-partition checkpoint barriers. Use `BaseEngine` unchanged. The existing runner already forwards `state_dir`, `hll_p`, `cm_width`, `cm_depth`, `deletions`. Proposed explicit strategy identifiers: `epoch_merge` (default) and `cm_hash`; normalize the default before building the output path. Use `hll_p ∈ {10,12,14}`, `cm_width ∈ {1024,4096,16384}`, `cm_depth=4`. Finish repairs in `on_epoch_end(k)` before exporting statistics and before feeding epoch k+1 events. Reject unknown strategies. No duplicate batch updates; keep CP1 fail-stop/replay semantics.

2. **Graph state — Member 2.** Keep `SparkState.apply_batch(batch_df) -> (before_slice, after_slice)` and existing `TouchedSlice` schemas. Include direct and reverse-reference subjects, all active values and resolved object types needed for their statistics. Before/after backing files must survive all consumers' Spark actions; cleanup only afterwards. Never collect the entire KG or all membership rows to the driver. **The exact (key, s) → cohort map is removed; do not introduce a replacement persistent membership table.** Provide distributed access to current active memberships of requested statistical keys for repair (logical requirement, API to be agreed). Initially the existing graph state is a correctness reference, not the final memory target; see State reduction below.

3. **Sketch deltas — Members 3 and 4.** For each membership family, emit set differences: `after - before` (+1) and `before - after` (-1). No update for unchanged membership. The last property value disappearing removes property membership; losing one of several values does not. Resolve all subject classes, all IRI object classes, Untyped/IRI/BNode and literal datatypes according to CP1. Preserve full triple identity, including nullable datatype and language. Aggregate signed frequency differences, omit zero deltas. Delta DataFrames are transient; they may be fused with sketch updates instead of materialized as five separate Spark actions.

4. **Count-Min — Member 3.** Use two independent CMS instances (one per frequency-key family, not one array per individual value key): `value_frequency_cms` keyed by `(cls,p,o,okind,dt,lang)` and `multiplicity_cms` keyed by `(cls,p,k)`. Both use the grid width and depth. Keep `value_frequency_deltas` to meet the assignment's value-frequency requirement; raw frequencies are not directly evaluated and must not be used to derive `max_count`. Multiplicity frequencies count subjects with exactly k values. Estimate max_count using positive-frequency candidate k values; CMS cannot enumerate keys, so retain/count candidate metadata and document collision-related phantom maxima and pruning. Use stable, unambiguous key encoding, signed linear updates on all depth rows, and valid deletions (strict turnstile). Proposed reusable API: `update(key, delta)`, `estimate(key)`, `state_bytes()`. Any separate deletion CMS is a third, independent instance/family; include all arrays and metadata in state. Do not decrement conservative updates as though they were exactly invertible.

5. **HLL & deletions — Member 4 (with Members 2 and 3).** One logical sketch per class, property and constraint key. Hash the subject ID; stable seed and precision across updates and merges. Both strategies consume the same membership deltas and target the current active graph.
   - **`epoch_merge` — bounded epoch sketches, no exact cohorts.** Keep a merged base HLL representing the end of the last completed epoch and an insertion HLL for the current epoch, per key (at most two retained arrays per key, plus dirty flags). On +1 insert into the current epoch HLL; on -1 mark the key dirty. At `on_epoch_end`, merge clean keys register-wise by maximum. For each dirty key, rebuild a fresh HLL from its *current active memberships* supplied by distributed graph-state access; replace its base and discard its old base/insertion history. Empty keys must yield zero and be retired if safe. Clear current epoch sketches/dirty flags for the next epoch. A fresh rebuild can temporarily allocate an extra array; account for this as temporary overhead. Do not keep a per-subject cohort map or unbounded historical epoch arrays. Reinsertion is handled by the current-state rebuild (dirty key) or ordinary merge (clean key). **Pure HLL merging cannot remove stale contributions.** This proposed repair policy explicitly costs reads of the graph for dirty keys; if many keys are dirty it may approach full re-extraction. Log repair scope and latency. It bounds retained arrays per key, not the number of keys or graph size. A scan-free, exact-deletion epoch merge with only ordinary HLL arrays is not claimed.
   - **`cm_hash` — counter-based deletion strategy.** Keep the signed deletion sketch independent of the two frequency CMS instances. Candidate implementation: use subject-hash `(register,rank)` bins keyed by `(statistical key, register, rank)`, update signed counts on membership deltas, and estimate the highest occupied rank after removals. Iterate the finite valid rank domain or maintain accounted candidate metadata. Collisions may retain phantom maxima; document approximation and empty-key handling. This is a proposed interpretation of entity-hash CMS, to be approved by M3/M4; a full-entity-hash alternative must specify how live ranks can be recovered without an unaccounted exact ID set. Standard CMS alone is not a distinct counter. The optional probabilistic rank reconstruction idea is not required for v2.

6. **Output and state accounting — all members.** Preserve `StatsTuple`, `epoch<k>.json`, `run_info.json` and the evaluator. Nonnegative finite estimates, constraint support ≤ property support ≤ class size; integer cardinality bounds with the kit's binary min_count. Proposed first normalization policy: round nonnegative support estimates to nearest integer (ties half-up), clamp property to class and constraint to property; omit zero-support keys. Set min_count=1 only if the positive rounded/clamped property support equals the class size; else 0. This is a reproducible rounding tolerance policy, not proof of full property coverage; evaluate it and approve before coding. Set max_count ≥ min_count and ≥1 for emitted properties, using multiplicity estimates and documented fallback if no candidate remains. Never use gold as input. Preserve ExactEngine as baseline; do not modify `kit/shapestream/` or `kit/data/`.

## State reduction & measurement (Member 2 with Member 4)

The full graph plus sketches can be larger than the exact baseline, whose aggregator already stores compact counts. No overall reduction is assumed. The proposed epoch policy removes cohort membership duplication; however, graph state still supplies membership changes and deletion repair. Evaluate a compact representation independently of the sketch implementation:

| Candidate | Required invariant |
|---|---|
| Dictionary-encoded IDs or compact distributed triple rows | Preserve subject/class/property/value identity; include dictionary bytes. Avoid a driver-wide dictionary. |
| Compact reverse IRI index `(o,s,p)` and deduplicated references | Keep exact affected-subject resolution; maintain reference multiplicities or equivalent active-edge semantics if multiple triples share an index key. |
| Lossless Parquet encoding/compression and compaction | Preserve before/after isolation and count all active base/delta/index files. Measure update/read cost. |
| Per-entity property/type summaries with compressed value identity | Must still detect duplicate inserts, valid deletions, last values, multi-class changes, raw value frequencies and reverse object-type changes. A hashed identity variant introduces collision risk; document it and agree before using. Do not drop raw data blindly. |

Start with lossless compression and removal of redundant state; choose any deeper graph replacement only after testing the five mock epochs and repair access. Do not assume property counts alone are sufficient for arbitrary deletions or value-frequency updates. Track the state breakdown at every epoch/configuration: `graph_bytes` (graph + reverse/dictionary indexes + live deltas), `sketch_bytes` (all live HLL/CMS arrays), `auxiliary_bytes` (key/candidate/dirty metadata and other persistent helpers). `state_mb = (graph_bytes + sketch_bytes + auxiliary_bytes) / 1024**2`; no double counting. Keep the existing total for evaluation; proposed diagnostic fields go in `run_info.json` per epoch without changing its required fields. Report temporary repair overhead separately if measured and report latency including repair. This is logical state (disk + driver summaries), not peak process RAM. Compare the same state definition for ExactEngine and SketchEngine.

## Which file is your Input / Output?

| Member | Module | Input | Expected output |
|---|---|---|---|
| **1** | `streaming_runner.py` | Stream + sketch configuration | Calls `BaseEngine`; epoch statistics and run information, distinct strategy names |
| **2** | `spark_state.py` | `batch_df`, requested repair keys | Existing `TouchedSlice` pair, distributed current-membership access, graph state size |
| **3** | `exact_agg.py`, `count_min.py` | Signed frequency deltas; shared slice-to-delta semantics | Independent value and multiplicity CMS updates/estimates/bytes; reusable CMS for M4 |
| **4** | `hll_sketches.py`, `sketch_engine.py` | M2 slices/repair access, membership deltas, M3 CMS | HLL updates, deletion strategies, `StatsTuple`, total state and common interface |
| **5** | `tests/test_hard_cases.py`, `run_experiments.py`, `scripts_team/plots.py` | CP1 fixtures + new CP2 fixtures + grid | Delta validation, accuracy, latency/state breakdown, 3-run means and plots |

## Shared Spark Schemas (`kit/engine/contracts.py`)

Existing `TouchedSlice` unchanged:

- `types_df`: `(s: string, cls: string)`
- `data_df`: `(s: string, p: string, o: string, okind: string, dt: string?, lang: string?)`
- `obj_types_df`: `(o: string, cls: string)`

Proposed transient deltas (add schema definitions to `contracts.py` after approval):

| Name | Columns | Semantics |
|---|---|---|
| `class_membership_deltas` | `cls, s, delta` | Enter/leave class |
| `property_membership_deltas` | `cls, p, s, delta` | Gain first/lose last property value |
| `constraint_membership_deltas` | `cls, p, vtype, s, delta` | Enter/leave resolved type membership |
| `multiplicity_deltas` | `cls, p, k, delta` | Change in number of subjects with exactly k distinct values |
| `value_frequency_deltas` | `cls, p, o, okind, dt, lang, delta` | Change in RDF value frequency across class subjects |

Identifiers are strings, dt/lang nullable, k positive integer, delta signed long and nonzero; membership delta is ±1, frequency delta may aggregate larger changes. No duplicate keys after aggregation. No k=0 bin. A value-type-only change does not change raw RDF value identity. Distributed repair rows use the same membership key columns excluding `delta`, filtered to requested keys; their exact implementation/API is open. Do not persist these rows as a separate exact membership index.

Common `BaseEngine` interface remains unchanged: `process_batch(batch_df,batch_id)`, `on_epoch_end(epoch)`, `current_stats() -> StatsTuple`, `state_mb() -> float`.

## Verification & experiments

Replay epochs 0–4 using exact logical deltas: compare all supports, class counts, cardinality bounds and constraint counts with the expected statistics; verify no negative counters. For epochs 0–2 read original CP1 fixtures; for epochs 3–4 read this directory. Test last-property loss, type removal, multiple subject classes and delete/reinsert; also test tied HLL maximum ranks and duplicate/no-op events. Test dirty-key rebuild including empty keys, clean merges, bounded retained arrays and absence of cohort mapping; compare against a fresh HLL at the same precision/seed. Test signed CMS updates, independent instances, collisions and candidate pruning. Approximate estimates are not required to equal exact gold bit-for-bit.

Run the 3×3 grid for both strategies, three repetitions per configuration (54 sketch runs per dataset), plus exact/batch baselines. Same machine and Spark settings; log seeds and configurations. Kafka rate 0 for timing, file source for accuracy. Use `shapestream.evaluate --results results/results_A.csv`. Required plots: F1 at σ=10, τ=0.1 by epoch; support MAPE vs total state MB across grid; latency per epoch for exact, sketch and batch. Report deletion-related error and graph/sketch/auxiliary breakdown.

## Decisions to approve before implementation

- M1/M4/M5: default `epoch_merge`, strategy names, output naming and diagnostic fields.
- M2/M4: bounded epoch repair policy, distributed repair API, graph shrink plan and benchmarks.
- M3/M4: independent CMS families, delta helper ownership, cm_hash rank-bin interpretation and candidate policy.
- All: rounding/min_count policy, state accounting and validation tolerances.

No existing engine files, CP1 fixtures or kit data are changed by this proposal.
