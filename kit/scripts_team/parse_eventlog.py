"""Turn one profiled run (Spark event log + phases.jsonl) into CSV tables.

    python scripts_team/parse_eventlog.py runs/prof/x

Reads <run>/eventlog/* (uncompressed JSON lines, also *.inprogress) and
<run>/phases.jsonl, and writes
  <run>/jobs.csv           one row per Spark job: phase, epoch, rep, call site,
                           wall time, task time, GC, spill, I/O and shuffle bytes
  <run>/phase_summary.csv  the same summed per (epoch, rep, phase), joined with the
                           driver-side wall time of each phase block
  <run>/buckets.csv        buckets rewritten per table and epoch (incremental runs)
Jobs started outside any phase() block get the phase "(unlabeled)": for the
incremental engine these are the streaming source and runner internals.
"""
from __future__ import annotations

import csv
import json
import sys
from collections import defaultdict
from pathlib import Path

METRICS = {
    "internal.metrics.executorRunTime": ("task_s", 1e-3),
    "internal.metrics.executorCpuTime": ("task_cpu_s", 1e-9),
    "internal.metrics.jvmGCTime": ("gc_s", 1e-3),
    "internal.metrics.memoryBytesSpilled": ("spill_mem_mb", 2 ** -20),
    "internal.metrics.diskBytesSpilled": ("spill_disk_mb", 2 ** -20),
    "internal.metrics.input.bytesRead": ("input_mb", 2 ** -20),
    "internal.metrics.input.recordsRead": ("input_rows", 1),
    "internal.metrics.output.bytesWritten": ("output_mb", 2 ** -20),
    "internal.metrics.shuffle.write.bytesWritten": ("shuffle_write_mb", 2 ** -20),
    "internal.metrics.shuffle.read.localBytesRead": ("shuffle_read_mb", 2 ** -20),
    "internal.metrics.shuffle.read.remoteBytesRead": ("shuffle_read_mb", 2 ** -20),
}
PEAK = "internal.metrics.peakExecutionMemory"
SUM_FIELDS = sorted({v[0] for v in METRICS.values()})
JOB_FIELDS = ["job_id", "epoch", "rep", "phase", "call_site", "result", "n_stages", "n_tasks",
              "job_wall_s"] + SUM_FIELDS + ["peak_exec_mb"]


def _num(v) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _task_metrics(tm: dict):
    """(field, value) pairs from the "Task Metrics" of a SparkListenerTaskEnd event."""
    mb = 2 ** -20
    yield "task_s", _num(tm.get("Executor Run Time")) * 1e-3
    yield "task_cpu_s", _num(tm.get("Executor CPU Time")) * 1e-9
    yield "gc_s", _num(tm.get("JVM GC Time")) * 1e-3
    yield "spill_mem_mb", _num(tm.get("Memory Bytes Spilled")) * mb
    yield "spill_disk_mb", _num(tm.get("Disk Bytes Spilled")) * mb
    yield "input_mb", _num((tm.get("Input Metrics") or {}).get("Bytes Read")) * mb
    yield "input_rows", _num((tm.get("Input Metrics") or {}).get("Records Read"))
    yield "output_mb", _num((tm.get("Output Metrics") or {}).get("Bytes Written")) * mb
    sr = tm.get("Shuffle Read Metrics") or {}
    yield "shuffle_read_mb", (_num(sr.get("Remote Bytes Read")) + _num(sr.get("Local Bytes Read"))) * mb
    yield "shuffle_write_mb", _num((tm.get("Shuffle Write Metrics") or {}).get("Shuffle Bytes Written")) * mb
    yield "peak_exec_mb", _num(tm.get("Peak Execution Memory")) * mb


def read_eventlog(run_dir: Path) -> list[dict]:
    # Spark 3: one file per app; Spark 4: eventlog_v2_<app>/events_<n>_<app> (+ appstatus marker)
    files = sorted(p for p in (run_dir / "eventlog").rglob("*")
                   if p.is_file() and not p.name.startswith((".", "appstatus")))
    if not files:
        raise FileNotFoundError(f"no event log in {run_dir / 'eventlog'}")
    jobs, stage_to_job, stage_rows = {}, {}, {}
    task_sums = defaultdict(dict)
    for f in files:
        with f.open(encoding="utf-8") as fh:
            for line in fh:
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:   # a truncated last line of an .inprogress log
                    continue
                kind = ev.get("Event")
                if kind == "SparkListenerJobStart":
                    props = ev.get("Properties") or {}
                    jid = ev["Job ID"]
                    jobs[jid] = {
                        "job_id": jid,
                        "submit_ms": ev.get("Submission Time"),
                        "epoch": props.get("shapestream.epoch", ""),
                        "rep": props.get("shapestream.rep", ""),
                        "phase": props.get("shapestream.phase") or "(unlabeled)",
                        "stage_ids": ev.get("Stage IDs", []),
                        "call_site": "",
                    }
                    for sid in ev.get("Stage IDs", []):
                        stage_to_job.setdefault(sid, jid)
                elif kind == "SparkListenerJobEnd":
                    j = jobs.get(ev["Job ID"])
                    if j is not None:
                        j["end_ms"] = ev.get("Completion Time")
                        j["result"] = (ev.get("Job Result") or {}).get("Result", "")
                elif kind == "SparkListenerTaskEnd":
                    tm = ev.get("Task Metrics") or {}
                    t = task_sums[ev.get("Stage ID")]
                    for field, val in _task_metrics(tm):
                        if field == "peak_exec_mb":
                            t[field] = max(t.get(field, 0.0), val)
                        else:
                            t[field] = t.get(field, 0.0) + val
                elif kind == "SparkListenerStageCompleted":
                    info = ev["Stage Info"]
                    row = {"name": info.get("Stage Name", ""), "n_tasks": info.get("Number of Tasks", 0)}
                    vals = defaultdict(float)
                    peak = 0.0
                    for acc in info.get("Accumulables", []):
                        name = acc.get("Name")
                        if name in METRICS:
                            field, scale = METRICS[name]
                            vals[field] += _num(acc.get("Value")) * scale
                        elif name == PEAK:
                            peak = max(peak, _num(acc.get("Value")) * 2 ** -20)
                    row.update(vals)
                    row["peak_exec_mb"] = peak
                    stage_rows[info["Stage ID"]] = row

    for sid, sums in task_sums.items():   # per-task records are the most reliable source
        if sid in stage_rows and sums:
            stage_rows[sid].update(sums)

    out = []
    for jid, j in sorted(jobs.items()):
        r = {k: j.get(k, "") for k in ("job_id", "epoch", "rep", "phase", "result")}
        r.update({f: 0.0 for f in SUM_FIELDS})
        r["peak_exec_mb"], r["n_stages"], r["n_tasks"] = 0.0, 0, 0
        sites = []
        for sid in j["stage_ids"]:
            if stage_to_job.get(sid) != jid or sid not in stage_rows:
                continue          # skipped stage, or already counted for an earlier job
            s = stage_rows[sid]
            r["n_stages"] += 1
            r["n_tasks"] += s["n_tasks"]
            for f in SUM_FIELDS:
                r[f] += s.get(f, 0.0)
            r["peak_exec_mb"] = max(r["peak_exec_mb"], s["peak_exec_mb"])
            if s["name"]:
                sites.append(s["name"].split(" at ")[-1].split("/")[-1])
        r["call_site"] = sites[-1] if sites else ""
        if j.get("submit_ms") and j.get("end_ms"):
            r["job_wall_s"] = (j["end_ms"] - j["submit_ms"]) / 1000
        else:
            r["job_wall_s"] = ""
        out.append(r)
    return out


def read_phases(run_dir: Path) -> list[dict]:
    p = run_dir / "phases.jsonl"
    if not p.exists():
        return []
    with p.open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def write_csv(path: Path, rows: list[dict], fields: list[str]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for row in rows:
            w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in row.items()})


def summarize(run_dir: Path) -> None:
    jobs = read_eventlog(run_dir)
    write_csv(run_dir / "jobs.csv", jobs, JOB_FIELDS)

    groups = defaultdict(lambda: {"n_jobs": 0, "job_wall_s": 0.0, **{f: 0.0 for f in SUM_FIELDS},
                                  "peak_exec_mb": 0.0, "driver_wall_s": 0.0, "driver_calls": 0})
    for j in jobs:
        g = groups[(str(j["epoch"]), str(j["rep"]), j["phase"])]
        g["n_jobs"] += 1
        g["job_wall_s"] += j["job_wall_s"] or 0.0
        for f in SUM_FIELDS:
            g[f] += j[f]
        g["peak_exec_mb"] = max(g["peak_exec_mb"], j["peak_exec_mb"])
    records = read_phases(run_dir)
    for rec in records:
        if rec.get("kind") == "phase":
            g = groups[(str(rec.get("epoch", "")), str(rec.get("rep", "")), rec["phase"])]
            g["driver_wall_s"] += rec["wall_s"]
            g["driver_calls"] += 1
    rows = [{"epoch": e, "rep": r, "phase": p, **v} for (e, r, p), v in sorted(groups.items())]
    write_csv(run_dir / "phase_summary.csv", rows,
              ["epoch", "rep", "phase", "n_jobs", "job_wall_s", "driver_wall_s", "driver_calls"]
              + SUM_FIELDS + ["peak_exec_mb"])

    buckets = [r for r in records if r.get("kind") == "buckets"]
    if buckets:
        write_csv(run_dir / "buckets.csv", buckets, ["epoch", "table", "rewritten", "total"])
    print(f"{run_dir}: {len(jobs)} jobs, {len(rows)} phase rows")


if __name__ == "__main__":
    for d in sys.argv[1:] or ["."]:
        summarize(Path(d))
