# CP1: exact engine results (accuracy, Kafka throughput, batch baseline)

- **Date:** 2026-11-28
- **Code:** branch `testing-spark-state`, commit `d73df57` (includes the `spark_state.py` changes: 3 collects per batch, `num_buckets=16`)
- **Environment:** course container `hy562-spark-lab` (Python 3.12.15, PySpark 4.2.0, 10 cores, `--driver-memory 4g`)
- **Runs:** 1 run per dataset. Accuracy does not vary between runs; the timings below are a single run, not the mean of 3.
- **Raw output:** `kit/runs/cp1/{toy,dblp}/file/` (`epoch*.json`, `run_info.json`) and `kit/runs/cp1/results_file.csv` (ignored by git)

Commands (from the Mac terminal, with `sx` = `docker exec -w /home/jovyan/work/Project/kit hy562-spark-lab`):

```zsh
sx python -m engine.streaming_runner --source file --stream data/$ds/streams/full \
   --engine exact --out runs/cp1/$ds/file --driver-memory 4g
sx python -m shapestream.evaluate --gold data/$ds/gold/epoch$k.json \
   --pred runs/cp1/$ds/file/epoch$k.json --run-info runs/cp1/$ds/file/run_info.json \
   --results runs/cp1/results_file.csv
```

## Accuracy

Every epoch and threshold reaches the CP1 target on both datasets.

| Dataset | Epoch | Classes found | Class count MAPE | Cardinality accuracy | F1 (σ=1 / 10 / 50) | Support MAPE (all σ) |
|---|---|---|---|---|---|---|
| toy  | 0 | 11/11 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |
| toy  | 1 | 11/11 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |
| toy  | 2 | 11/11 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |
| dblp | 0 | 22/22 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |
| dblp | 1 | 23/23 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |
| dblp | 2 | 23/23 | 0.0 | 1.0 | 1.0 / 1.0 / 1.0 | 0.0 |

Number of constraints that pass each threshold (gold = predicted in every row):

| Dataset | Epoch | σ=1, τ=0 | σ=10, τ=0.1 | σ=50, τ=0.25 |
|---|---|---|---|---|
| toy  | 0 | 55 | 53 | 42 |
| toy  | 1 | 61 | 53 | 42 |
| toy  | 2 | 63 | 54 | 44 |
| dblp | 0 | 426 | 206 | 175 |
| dblp | 1 | 451 | 207 | 176 |
| dblp | 2 | 450 | 207 | 176 |

## Timing and state (file source, single run)

| Dataset | Epoch | Events | Latency (s) | Events/s | State (MB) |
|---|---|---|---|---|---|
| toy  | 0 | 6,972     | 8.26  | 844     | 0.824   |
| toy  | 1 | 589       | 3.36  | 175     | 0.216   |
| toy  | 2 | 597       | 2.68  | 223     | 0.219   |
| dblp | 0 | 2,959,776 | 25.28 | 117,075 | 52.871  |
| dblp | 1 | 66,878    | 16.56 | 4,039   | 106.690 |
| dblp | 2 | 35,774    | 13.50 | 2,651   | 106.781 |

## Throughput and latency (Kafka, `--rate 0`, dblp, mean of 3 runs)

Each run replays the stream into a new topic (`kg-dblp-cp1-r1..3`) and then runs the engine on it:

```zsh
sx python -m shapestream.replay_to_kafka --stream data/dblp/streams/full --topic kg-dblp-cp1-r$r --rate 0
sx python -m engine.streaming_runner --source kafka --topic kg-dblp-cp1-r$r \
   --stream data/dblp/streams/full --engine exact --out runs/cp1/dblp/kafka_r$r --driver-memory 4g
```

The statistics of all 3 runs equal gold exactly at every epoch (classes, properties and constraints compared directly).

| Epoch | Events | Latency per run (s) | Mean latency (s) | Std. dev. (s) | Mean events/s | State (MB) |
|---|---|---|---|---|---|---|
| 0 | 2,959,776 | 28.70 / 28.30 / 26.42 | 27.81 | 1.22 | 106,574 | 52.871 |
| 1 | 66,878    | 15.76 / 15.05 / 15.39 | 15.40 | 0.36 | 4,344   | 106.690 |
| 2 | 35,774    | 14.79 / 14.06 / 13.82 | 14.22 | 0.50 | 2,518   | 106.781 |

- The latency covers only the engine reading from Kafka. The replay itself happens before the engine starts and is slower: about 120 s for epoch 0, 2.6 s for epoch 1 and 1.4 s for epoch 2, limited by the Python producer.
- The state size is the same in all 3 runs, so the jump from 52.9 to 106.7 MB is deterministic (see observation 2).

## Batch baseline (full recompute, dblp, 3 repetitions)

`gold_shapes.batch_stats` on each snapshot, i.e. extracting the statistics from scratch:

```zsh
sx python scripts_team/benchmark_batch.py --data data/dblp --repeats 3 \
   --driver-memory 4g --output runs/cp1/dblp/batch.json
```

| Epoch | Mean (s) | Min (s) | Max (s) |
|---|---|---|---|
| 0 | 6.84 | 5.15 | 9.99 |
| 1 | 5.04 | 4.96 | 5.12 |
| 2 | 4.97 | 4.47 | 5.58 |

The epoch-0 maximum (9.99 s) is the first repetition and includes Spark warm-up.

## Incremental vs. batch (dblp, means of 3)

| Epoch | Events | Incremental, Kafka (s) | Batch recompute (s) | Incremental / batch |
|---|---|---|---|---|
| 0 | 2,959,776 | 27.81 | 6.84 | 4.1× |
| 1 | 66,878    | 15.40 | 5.04 | 3.1× |
| 2 | 35,774    | 14.22 | 4.97 | 2.9× |

On the 1% dblp sample, the incremental engine is still about 3× slower than recomputing from scratch on update epochs. The batch path reads one prepared Parquet snapshot and runs a few aggregations over about 3M rows, which fits easily in memory. The incremental path pays a fixed cost per batch: parsing events, several Spark jobs, and rewriting the affected state buckets. With 16 buckets, a dblp update epoch touches most of them, so it rewrites about 100 MB of state each time. Batch cost grows with the graph, while incremental cost grows with the touched subjects and buckets, so the comparison should turn around on a larger graph. That has not been measured here.

## Observations

1. **dblp is much faster than in the report's Table 2.** The streaming times there are 178.7 / 181.8 / 169.3 s; this run took 25.3 / 16.6 / 13.5 s. Table 2 comes from older code, or from the container with the broken network, and should be replaced. The 3 Kafka runs confirm the new numbers (mean 27.8 / 15.4 / 14.2 s) and are the throughput and latency figures the protocol asks for.
2. **The state size is not consistent between epoch 0 and later epochs.** dblp goes from 52.9 MB to 106.7 MB, while toy goes from 0.82 MB down to 0.22 MB. The graph changes by only a few percent per epoch, so neither jump reflects how much data there is. A likely cause is how many Parquet files each write produces and how well they compress, not the amount of state. This needs a check before `state_mb` is reported or plotted.
