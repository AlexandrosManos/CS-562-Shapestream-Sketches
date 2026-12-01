"""Run a parameter grid of profiled engine and batch runs, unattended.

Run inside the course container, from kit/ (detached, so the Mac terminal can close):

    docker exec -d -w /home/jovyan/work/Project/kit hy562-spark-lab \
        sh -c 'python scripts_team/run_sweep.py --name s1 > runs/sweep_s1.log 2>&1'

    python scripts_team/run_sweep.py --name s1 --dry-run      # list the runs, no Spark

Grid (each list is a CLI option; defaults in brackets):
    --datasets dblp            --sources file (file and/or kafka)
    --buckets 16 64            --memory 4g 1g      --shuffle 8
    --repeats 3                --no-overhead-check (skip the unprofiled baseline runs)

Every run is a fresh process (driver memory needs a fresh JVM) and gets its own folder
runs/sweep/<name>/<run_id>/ with params.json, stdout.log, the runner/batch output,
eventlog/, phases.jsonl, jobs.csv, phase_summary.csv and status.json. Runs whose
status.json says "done" or "failed" are skipped, so re-running the same command
resumes after an interruption (--retry-failed retries the failed ones). Repeats are
the outer loop, so slow drift of the machine spreads over all configurations.
After each run one row is appended to runs/sweep/<name>/summary.csv.
Kafka runs replay each dataset once per sweep into its own topic and reuse it.
"""
from __future__ import annotations

import argparse
import csv
import itertools
import json
import os
import subprocess
import sys
import time
from pathlib import Path

KIT = Path(__file__).resolve().parents[1]
SCRIPTS = KIT / "scripts_team"
PY = sys.executable
OOM_MARKERS = ("java.lang.OutOfMemoryError", "UNABLE_TO_ACQUIRE_MEMORY", "GC overhead limit")
SUMMARY_FIELDS = (["run_id", "kind", "dataset", "source", "driver_memory", "num_buckets",
                   "shuffle_partitions", "profile", "rep", "status", "reason", "returncode",
                   "wall_s", "oom_seen", "exact"]
                  + [f"epoch{k}_s" for k in range(6)] + [f"epoch{k}_state_mb" for k in range(6)])


def plan(a) -> list[dict]:
    runs = []
    for rep in range(1, a.repeats + 1):
        for ds, mem, sh in itertools.product(a.datasets, a.memory, a.shuffle):
            for src, nb in itertools.product(a.sources, a.buckets):
                runs.append(dict(kind="incremental", dataset=ds, source=src, driver_memory=mem,
                                 num_buckets=nb, shuffle_partitions=sh, profile=True, rep=rep))
            runs.append(dict(kind="batch", dataset=ds, source="snapshot", driver_memory=mem,
                             num_buckets=None, shuffle_partitions=sh, profile=True, rep=rep))
        if a.overhead_check:     # same default config without profiling, to measure its cost
            ds, mem, sh = a.datasets[0], a.memory[0], a.shuffle[0]
            runs.append(dict(kind="incremental", dataset=ds, source=a.sources[0], driver_memory=mem,
                             num_buckets=a.buckets[0], shuffle_partitions=sh, profile=False, rep=rep))
            runs.append(dict(kind="batch", dataset=ds, source="snapshot", driver_memory=mem,
                             num_buckets=None, shuffle_partitions=sh, profile=False, rep=rep))
    for r in runs:
        nb = f"b{r['num_buckets']}" if r["num_buckets"] else "batch"
        r["run_id"] = (f"{r['kind'][:3]}_{r['dataset']}_{r['source']}_{nb}_m{r['driver_memory']}"
                       f"_s{r['shuffle_partitions']}_{'prof' if r['profile'] else 'noprof'}_r{r['rep']}")
    return runs


def env_for(r: dict) -> dict:
    env = dict(os.environ)
    env.pop("PYSPARK_SUBMIT_ARGS", None)
    env.pop("SHAPESTREAM_PROFILE_DIR", None)
    env["SHAPESTREAM_SHUFFLE_PARTITIONS"] = str(r["shuffle_partitions"])
    if r["num_buckets"]:
        env["SHAPESTREAM_NUM_BUCKETS"] = str(r["num_buckets"])
    return env


def ensure_topic(sweep_dir: Path, dataset: str, name: str, log) -> str:
    topic = f"kg-sweep-{name}-{dataset}"
    marker = sweep_dir / f"topic_{dataset}.done"
    if not marker.exists():
        log(f"replaying {dataset} into Kafka topic {topic} (once for this sweep)")
        with (sweep_dir / f"replay_{dataset}.log").open("w") as fh:
            subprocess.run([PY, "-m", "shapestream.replay_to_kafka", "--stream",
                            f"data/{dataset}/streams/full", "--topic", topic, "--rate", "0"],
                           cwd=KIT, stdout=fh, stderr=subprocess.STDOUT, check=True)
        marker.write_text(topic)
    return topic


def command(r: dict, run_dir: Path, topic: str | None) -> list[str]:
    flag = [] if r["profile"] else ["--no-profile"]
    if r["kind"] == "batch":
        return [PY, str(SCRIPTS / "profile_batch.py"), "--data", f"data/{r['dataset']}",
                "--profile-dir", str(run_dir), "--repeats", "1",
                "--driver-memory", r["driver_memory"], *flag]
    runner = ["--engine", "exact", "--stream", f"data/{r['dataset']}/streams/full",
              "--out", str(run_dir / "out"), "--driver-memory", r["driver_memory"],
              "--variant", r["run_id"]]
    if r["source"] == "kafka":
        runner = ["--source", "kafka", "--topic", topic, *runner]
    return [PY, str(SCRIPTS / "profile_run.py"), "--profile-dir", str(run_dir), *flag, "--", *runner]


def check_exact(r: dict, run_dir: Path) -> str:
    sys.path.insert(0, str(KIT))
    from shapestream.common import read_stats
    gold = sorted((KIT / "data" / r["dataset"] / "gold").glob("epoch*.json"))
    for g in gold:
        p = run_dir / "out" / g.name
        if not p.exists() or read_stats(str(p))[1:] != read_stats(str(g))[1:]:
            return "no"
    return "yes"


def epoch_times(r: dict, run_dir: Path) -> dict:
    if r["kind"] == "batch":
        p = run_dir / "batch.json"
        d = json.loads(p.read_text()) if p.exists() else {}
        return {f"epoch{k}_s": round(v["mean_s"], 3) for k, v in d.items()}
    p = run_dir / "out" / "run_info.json"
    d = json.loads(p.read_text()) if p.exists() else {}
    out = {}
    for k, v in d.items():
        out[f"epoch{k}_s"] = v.get("latency_s")
        out[f"epoch{k}_state_mb"] = v.get("state_mb")
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--name", required=True, help="sweep name; output in runs/sweep/<name>/")
    ap.add_argument("--datasets", nargs="+", default=["dblp"])
    ap.add_argument("--sources", nargs="+", default=["file"], choices=["file", "kafka"])
    ap.add_argument("--buckets", nargs="+", type=int, default=[16, 64])
    ap.add_argument("--memory", nargs="+", default=["4g", "1g"])
    ap.add_argument("--shuffle", nargs="+", type=int, default=[8])
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--timeout", type=int, default=1800, help="seconds per run before it is killed")
    ap.add_argument("--no-overhead-check", dest="overhead_check", action="store_false")
    ap.add_argument("--retry-failed", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    sweep_dir = KIT / "runs" / "sweep" / a.name
    runs = plan(a)
    if a.dry_run:
        for r in runs:
            print(r["run_id"])
        n_inc = sum(r["kind"] == "incremental" for r in runs)
        print(f"{len(runs)} runs ({n_inc} incremental, {len(runs) - n_inc} batch); "
              f"rough time on dblp 1%: {round((n_inc * 95 + (len(runs) - n_inc) * 45) / 60)} min")
        return
    sweep_dir.mkdir(parents=True, exist_ok=True)
    (sweep_dir / "sweep.json").write_text(json.dumps(vars(a), indent=2) + "\n")

    def log(msg: str) -> None:
        line = f"[{time.strftime('%H:%M:%S')}] {msg}"
        print(line, flush=True)
        with (sweep_dir / "sweep.log").open("a") as fh:
            fh.write(line + "\n")

    summary = sweep_dir / "summary.csv"
    log(f"sweep {a.name}: {len(runs)} runs")
    for i, r in enumerate(runs, 1):
        run_dir = sweep_dir / r["run_id"]
        status_p = run_dir / "status.json"
        if status_p.exists():
            st = json.loads(status_p.read_text())
            if st["status"] == "done" or (st["status"] == "failed" and not a.retry_failed):
                continue
        run_dir.mkdir(parents=True, exist_ok=True)
        for stale in ("phases.jsonl",):
            (run_dir / stale).unlink(missing_ok=True)
        (run_dir / "params.json").write_text(json.dumps(r, indent=2) + "\n")
        topic = ensure_topic(sweep_dir, r["dataset"], a.name, log) if r["source"] == "kafka" else None

        log(f"[{i}/{len(runs)}] {r['run_id']}")
        t0 = time.time()
        reason = ""
        with (run_dir / "stdout.log").open("w") as fh:
            try:
                rc = subprocess.run(command(r, run_dir, topic), cwd=KIT, env=env_for(r),
                                    stdout=fh, stderr=subprocess.STDOUT, timeout=a.timeout).returncode
            except subprocess.TimeoutExpired:
                rc, reason = -9, f"timeout after {a.timeout}s"
        wall = round(time.time() - t0, 1)
        text = (run_dir / "stdout.log").read_text(errors="replace")
        oom = any(m in text for m in OOM_MARKERS)
        status = "done" if rc == 0 else "failed"
        if rc != 0 and not reason:
            reason = "out of memory" if oom else f"exit code {rc}"
        exact = check_exact(r, run_dir) if (status == "done" and r["kind"] == "incremental") else ""
        if status == "done" and r["profile"]:
            try:
                sys.path.insert(0, str(SCRIPTS))
                from parse_eventlog import summarize
                summarize(run_dir)
            except Exception as e:              # keep the sweep going; the raw log stays
                reason = f"parse failed: {e}"
        st = {"status": status, "reason": reason, "returncode": rc, "wall_s": wall,
              "oom_seen": oom, "exact": exact}
        status_p.write_text(json.dumps(st, indent=2) + "\n")
        row = {**r, **st, **epoch_times(r, run_dir)}
        new = not summary.exists()
        with summary.open("a", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=SUMMARY_FIELDS, extrasaction="ignore")
            if new:
                w.writeheader()
            w.writerow(row)
        log(f"    {status}{' (' + reason + ')' if reason else ''}, {wall}s, exact={exact or '-'}")
    log("sweep finished")


if __name__ == "__main__":
    main()
