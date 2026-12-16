# Final grid results (Team A1)

Material for the Experiments and Discussion sections of `report.tex`. Every number here comes from the files listed at the end.

## Setup

- **Code.** `main` at `2f8688a` (PR #16 merged).
- **Machine.** One machine, `hy562/spark-lab:2026` container (Spark 4.2.0, `local[*]`, 10 cores, 8 GB for Docker), driver memory 4g, `spark.sql.shuffle.partitions=8`.
- **Data.** toy and DBLP 1% sample (releases 2026-09-01 / 10-03 / 11-01).

  | Epoch | DBLP events | Insertions | Deletions |
  | --- | --- | --- | --- |
  | 0 | 2,959,776 | 2,959,776 | 0 |
  | 1 | 66,878 | 56,674 | 10,204 |
  | 2 | 35,774 | 20,207 | 15,567 |

- **Grid.** The exact engine, plus HLL p ∈ {10, 12, 14} × Count-Min width ∈ {2^10, 2^12, 2^14} (depth 4) × deletion strategy s1 (per-epoch HLL merge) and s2 (Count-Min over entity hashes). Each configuration ran 3 times in sequence (19 configurations, 57 runs per source).
- **Sources.**
  - The file source (`trigger(availableNow=True)`) is used for accuracy, on toy and DBLP.
  - Kafka, replayed once at full rate into `kg-dblp`, is used for latency and throughput, on DBLP.
- **Batch baseline.** `gold_shapes` re-extraction of each DBLP snapshot, 3 repeats.
- **Metrics.** Unless stated otherwise, the metrics are at σ=10, τ=0.1. The evaluator also writes rows for (1, 0) and (50, 0.25).

## Accuracy

Support MAPE (%) on DBLP is averaged over the three widths, because on DBLP width does not change it. The three runs of every configuration produced identical accuracy, so the standard deviation across runs is 0.

| Strategy | p | Epoch 0 | Epoch 1 | Epoch 2 |
| --- | --- | --- | --- | --- |
| exact | – | 0 | 0 | 0 |
| s1 | 10 | 1.93 | 1.77 | 1.60 |
| s1 | 12 | 1.27 | 1.29 | 1.11 |
| s1 | 14 | 0.50 | 0.50 | 0.70 |
| s2 | 10 | 1.93 | 1.76 | **9.84** |
| s2 | 12 | 1.27 | 1.32 | **9.40** |
| s2 | 14 | 0.50 | 0.51 | **8.85** |

- **F1.**
  - F1 is 1.0 for the exact engine and for every s1 configuration in every epoch, on both datasets.
  - The only drops below 1.0 at σ=10 are DBLP s2 p=12 in epoch 2 (0.9952) and toy s2 p=10 w=16384 in epoch 2 (0.9907).
  - The lowest F1 at any threshold is 0.9943 on DBLP (both strategies at p=10, every width, σ=50, epoch 0) and 0.9655 on toy (s2 p=10 w=1024, σ=50, epoch 1).
  - At these thresholds, HLL errors of 1–2% rarely move a shape across σ or τ.
- **Support error follows HLL theory and p.** Going from p=10 to 12 to 14 gives a MAPE of about 1.9%, 1.2% and 0.5%.
  - This is below the standard error 1.04/√2^p (3.3%, 1.6% and 0.8%), because many groups are small enough that the estimator's small-range correction is close to exact.
  - The class-size MAPE behaves the same way (2.0%, 0.95% and 0.37% in epoch 0).
  - toy gives similar numbers (s1: 1.8%, 1.0% and 0.4%).
- **On DBLP, Count-Min width only affects maxCount.** On toy it also changes s2's support error (see the next section).
  - It does not change DBLP support or F1, for either strategy.
  - Cardinality accuracy is 1.0 at w=4096 and w=16384 in every epoch. At w=1024 it is 0.997 in DBLP epoch 2, where 1 of 341 (C, p) maxCounts is overestimated through collisions.
  - The exact minCount fix (from PR #16) keeps minCount exact everywhere.
  - The Count-Min accuracy study (`count_min/`) shows the cause. In DBLP epoch 2, the multiplicity sketch is exact for 84.7%, 99.6% and 100% of keys at widths 1024, 4096 and 16384. The mean absolute error of value frequencies falls from 3444 to 814 to 188, roughly 1/w, and the mean and 99th-percentile errors stay below the ε·N bound. The bound is probabilistic, and the maximum error exceeds it at w=1024 and w=16384.

## Error growth with deletions

`results_A_deletion_growth.csv` gives the support MAPE averaged over the 9 configurations × 3 runs of each strategy.

| | Cumulative deletions | s1 | s2 |
| --- | --- | --- | --- |
| DBLP epoch 0 | 0 | 1.23% | 1.23% |
| DBLP epoch 1 | 10,204 | 1.19% | 1.20% |
| DBLP epoch 2 | 25,771 | 1.14% | **9.36%** |
| toy epoch 0 | 0 | 1.07% | 1.07% |
| toy epoch 1 | 199 | 0.93% | 3.83% |
| toy epoch 2 | 401 | 1.03% | 6.36% |

- **s1 does not accumulate error.**
  - When a group loses members, s1 marks it dirty and rebuilds its HLL from the current members in Spark at the end of the epoch.
  - So after each epoch the error is that of a fresh HLL, whatever the number of deletions.
- **s2 accumulates error once removed entities matter.**
  - The deletion Count-Min holds about 2.8M (group, register, rank) bins on DBLP, which is far more than 4 × w counters. That count was measured at p=12, w=4096, where every counter was occupied. MAPE is identical at all three widths, which suggests that the other widths are saturated too.
  - On toy, which has far fewer bins, width does matter for s2: the epoch 2 MAPE, averaged over p, is 8.93%, 8.36% and 1.80% at w=1024, 4096 and 16384. This is consistent with collisions being the cause.
  - When a counter cannot reach zero, the rank of an entity that has left stays visible, and supports drift upward.
  - DBLP epoch 1 (10.2k deletions) does not show it yet. Epoch 2 (15.6k more deletions) moves the error from about 1.2% to about 9.4%. We did not separate how much of the jump comes from which groups lost members.
  - On toy the drift starts in epoch 1, because there the deletions are a larger share of the data.

## Memory

`state_mb` is the size of the Spark graph state on disk (active Parquet files) plus the sketches and driver metadata. The breakdown below is in MB, for DBLP epoch 2 at w=4096.

| Configuration | Graph state | Sketches | Driver metadata | `state_mb` |
| --- | --- | --- | --- | --- |
| exact | 105.0 | – | 0.39 (exact counters) | 105.4 |
| s1, p=10 | 105.0 | 1.04 | 0.24 | 106.3 |
| s1, p=12 | 105.0 | 3.43 | 0.24 | 108.7 |
| s1, p=14 | 105.0 | 12.97 | 0.24 | 118.3 |
| s2, p=10 | 105.0 | 0.38 | 124.6 | 230.0 |
| s2, p=12 | 105.0 | 0.38 | 190.8 | 296.2 |
| s2, p=14 | 105.0 | 0.38 | 465.4 | 570.9 |

- **Width costs little memory.**
  - The two Count-Min sketches (value frequencies and multiplicities) take 4 × w × 8 bytes each, so 32 KB, 128 KB and 512 KB per sketch.
  - Going from w=1024 to w=16384 adds about 1 MB (s1 p=12 grows from 3.24 to 4.18 MB of sketches).
- **On the DBLP 1% sample, sketches do not reduce memory.**
  - Both engines need the same distributed graph state (about 105 MB) to find touched subjects and to repair memberships, and that state dominates.
  - The exact per-class and per-property counters are only 0.39 MB, because the sample has a few hundred (C, p) groups. HLL registers take 2^p bytes per group, so at every tested p the sketches are larger than the counters they replace.
  - Sketches pay off when there are many groups with large distinct counts, or when the driver cannot hold exact counters (full DBLP). Neither is the case in the 1% sample.
- **s2 pays in driver memory for deletions.** Each group keeps a Python set of candidate bins, so that it can rebuild registers after a removal. These sets dominate (125–465 MB) and grow with p, because there are more registers and therefore more distinct (register, rank) bins.

## Latency and throughput (DBLP, Kafka source)

The figures are the mean ± standard deviation over all configurations of a strategy and 3 runs each. Latency is the time to process an epoch.

| | Epoch 0 (2.96M events) | Epoch 1 (67k) | Epoch 2 (36k) |
| --- | --- | --- | --- |
| exact | 42.7 ± 4.2 s | 23.2 ± 0.5 s | 23.8 ± 4.8 s |
| s1 | 46.7 ± 2.4 s | 27.9 ± 1.7 s | 30.7 ± 2.2 s |
| s2 | 50.7 ± 5.0 s | 20.1 ± 1.7 s | 18.1 ± 1.7 s |
| batch re-extraction | 6.9 ± 2.3 s | 6.8 ± 0.3 s | 6.0 ± 0.8 s |

- **Throughput in epoch 0** is about 70k (exact), 64k (s1) and 59k (s2) events/s. In epochs 1–2 it is 1.2k–3.4k events/s, because those epochs are small and the time per epoch is dominated by fixed costs.
- **Kafka vs. file source.**
  - For the sketch engine, the Kafka source adds little (s1 epoch 0: 46.7 s with Kafka vs. 40.0 s from files).
  - For the exact engine it adds more (25.7 s → 42.7 s in epoch 0, 14.8 s → 23.8 s in epoch 2), and the variation from run to run is higher.
  - The file-source numbers are in `results_A_summary.csv`.
- **Incremental epochs are not cheaper than batch re-extraction at this scale.**
  - Re-extracting a whole 1% snapshot takes about 6–7 s, while every incremental epoch costs 15–30 s.
  - The incremental engines pay fixed Spark work in every epoch, whatever its size: updating the graph state, materializing the touched slices before and after, joining to entity types, and (in s1) rebuilding dirty groups (9–11 s in an earlier profiling run at p=12, w=4096 from files, not measured in this grid).
  - The 1% snapshot is small enough to be re-read and summarised in one pass. The incremental approach is designed for graphs too large to rescan every epoch, or for epochs much smaller than the graph.
  - This is a threat to validity worth stating, not a bug.
- **s1 vs. s2.**
  - s1 is slower in epochs 1–2 because of the dirty-group rebuild.
  - s2 is faster after epoch 0 because it never rescans members, but it pays for that in accuracy (above) and driver memory.
  - s2 beats the exact engine on the updates only with Kafka (epoch 2: 18.1 s vs. 23.8 ± 4.8 s). From files the exact engine is faster (epoch 1: 17.0 s vs. 22.4 s; epoch 2: 14.8 s vs. 19.9 s).
  - Higher p makes s2 slower (epoch 0: 45.5, 50.1 and 56.3 s), because it has more candidate bins. s1 is flat in p.

## Toy

- The exact engine gets F1 1.0 and support MAPE 0 in every epoch.
- s1 gets F1 1.0 everywhere, with MAPE 0.3–1.8%.
- s2 gets F1 ≥ 0.9907, with MAPE up to 9.1% in epoch 2 (p=12, w=1024).
- Latency is 2.5–10 s per epoch, almost all of it fixed Spark cost.

## Points to make in the report

1. A1 meets its accuracy target on DBLP: F1 ≥ 0.995 at σ=10, τ=0.1 for every configuration and epoch. With s1, support MAPE is ≤ 2% and does not grow with deletions.
2. p controls the support error as HLL theory predicts. On DBLP, width controls only maxCount, and w ≥ 4096 is enough for exact maxCount. On toy, a wider sketch also reduces s2's support error.
3. Of the two deletion strategies, s1 (rebuild from the distributed state) is accurate and cheap in memory but costs latency. s2 (deletion Count-Min) updates faster than s1 but saturates on DBLP, and its error grows with deletions (1.2% → 9.4%). Its candidate sets dominate driver memory.
4. Honest negative results at this scale:
   - sketches do not shrink `state_mb`, because the graph state dominates;
   - batch re-extraction of a 1% snapshot is faster than one incremental epoch.
   Both follow from the small sample, and the report should say so.
5. The exact minCount fix (PR #16) took cardinality accuracy from 0.987 to 1.0 on DBLP. It is worth one sentence in the Variant section.

## Files

| File | Contents |
| --- | --- |
| `results_A.csv` | File-source runs: toy and DBLP, all configurations × 3 runs × 3 epochs × 3 thresholds. |
| `results_A_kafka.csv` | Kafka runs, DBLP. |
| `results_A_summary.csv`, `results_A_kafka_summary.csv` | Mean and standard deviation over the 3 runs. |
| `results_A_deletion_growth.csv` | Support MAPE against cumulative deletions, per strategy. |
| `results_A*.manifest.json` | Machine, Spark settings and configuration of every run. |
| `batch_reextraction.json` | Batch baseline timing. |
| `count_min/{toy,dblp}_accuracy.csv` | Count-Min accuracy per width and family, regenerated on `main`. |
| `figures/f1_per_epoch.png`, `figures/support_mape_vs_state_mb.png`, `figures/latency_per_epoch.png` | The three required plots (`scripts_team/plots.py`). |
| `figures/count_min_width.*`, `figures/count_min_deletions.*` | Count-Min figures (`scripts_team/plot_count_min.py`). |

The state breakdown table was measured with a single run of each configuration, by logging `state_breakdown()` at each epoch.
