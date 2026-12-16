# Our sketches compared with library sketches

We wrote our own HyperLogLog and Count-Min. To see what a library would change, we replaced one sketch at a time and compared each version with our engine. These versions are experiments only. The results in `final_results.md` all come from our own sketches.

## What we ran

We tested three replacements: Spark's built-in `hll_sketch_agg` for the HLLs of S1, the HLL of Apache DataSketches (Python package `datasketches` 5.2.0) for the same HLLs, and the DataSketches Count-Min for all our Count-Min sketches. S2 kept our HLL in every test, because it needs the individual registers and the libraries do not expose them.

All runs used DBLP 1% from files, with p=12, w=4096, depth 4 and a 4 GB driver. Each version ran three times, alternating with our engine on the same machine. The Count-Min versions ran in a separate session with their own baseline, so each row should be read on its own.

## What we found

Time is the total latency of the three epochs, averaged over the three runs. MAPE is the support MAPE after epoch 2, at σ=10 and τ=0.1.

| Replacement | Strategy | Time, ours | Time, library | MAPE, ours | MAPE, library | State, ours | State, library |
|---|---|---|---|---|---|---|---|
| Spark HLL | S1 | 101.7 s | 88.8 s | 1.11% | 0.56% | 108.7 MB | 107.1 MB |
| DataSketches HLL | S1 | 101.7 s | 99.3 s | 1.11% | 0.66% | 108.7 MB | 106.6 MB |
| DataSketches Count-Min | S1 | 105.3 s | 106.3 s | 1.11% | 1.11% | 108.7 MB | 108.7 MB |
| DataSketches Count-Min | S2 | 92.7 s | 85.4 s | 9.40% | 9.40% | 296.2 MB | 296.2 MB |

F1 was the same as ours in every run. It was 1.0 everywhere except S2 in epoch 2, where both versions gave 0.9952.

Spark's HLL was the only clear improvement. It took about 13% less time and halved the error. The total state barely changed, because the graph alone takes about 105 MB.

The error depends on the hash function, so one dataset is not enough to say that a library HLL is more accurate. We therefore simulated both estimators on the group sizes of DBLP epoch 0, with 24 random hashes. The simulation used the DataSketches HLL, which is the same type of sketch that Spark builds.

| Mean error in the simulation | p=10 | p=12 | p=14 |
|---|---|---|---|
| Our HLL | 2.01% | 0.94% | 0.49% |
| DataSketches HLL | 1.61% | 0.58% | 0.20% |

The gain comes mostly from small and medium groups, which the library stores almost exactly. On the real data, one run at p=14 agreed with this (0.19% with Spark against 0.70% with ours in epoch 2). One run at p=10 did not (1.92% against 1.60%).

The library Count-Min gave the same statistics as ours and used the same memory. The S2 time difference is not conclusive, because our own S2 average changed from 87.8 s to 92.7 s between the two sessions. S2 also kept its 9.40% error in epoch 2 with the library's different hash function, at all three widths. This supports our explanation that the deletion sketch is saturated.

## Why we kept our own sketches

S1 and S2 must use the same HLL for a fair comparison of the two deletion strategies, and S2 cannot use a library HLL. The `datasketches` package is also missing from the course image. No library we tested removes members from an HLL, so the deletion strategies would remain our own code in any case.

We did not test these versions with Kafka.
