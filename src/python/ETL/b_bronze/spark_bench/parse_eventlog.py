"""Tóm tắt event log Spark của 1 lần chạy (results/<label>/eventlog/app-*).

In ra và ghi results/<label>/stages.csv, executors.csv, app.json:
  - mỗi stage: số task, thời gian (submit -> complete), tổng thời gian chạy/CPU của task,
    spill (memory = kích thước trong bộ nhớ, disk = kích thước file ghi ra), shuffle, số dòng đọc/ghi,
    peak execution memory lớn nhất của 1 task, task chạy trên executor nào
  - mỗi executor: host, số task, thời gian chạy, đỉnh JVM heap / execution memory / RSS
Chạy: python parse_eventlog.py <label> [<label> ...]
"""
import csv
import json
import pathlib
import sys
from collections import defaultdict

HERE = pathlib.Path(__file__).resolve().parent
MiB = 1024 * 1024


def read_lines(out: pathlib.Path):
    """Spark 4 ghi event log dạng thư mục eventlog_v2_<app>/events_<n>_<app>[.zstd] (nén zstd mặc định)."""
    files = sorted((out / "eventlog").rglob("events_*")) or sorted((out / "eventlog").glob("app-*"))
    if not files:
        raise SystemExit(f"không có event log trong {out / 'eventlog'}")
    for f in sorted(files, key=lambda p: int(p.name.split("_")[1]) if p.name.startswith("events_") else 0):
        if f.suffix == ".zstd":
            import io
            import zstandard
            with f.open("rb") as fh:
                yield from io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(fh), encoding="utf-8")
        else:
            yield from f.open(encoding="utf-8")


def parse(label: str) -> dict:
    out = HERE / "results" / label
    stages, tasks = {}, defaultdict(list)
    execs = defaultdict(lambda: {"host": "?", "tasks": 0, "run_ms": 0, "cpu_ms": 0, "peak": defaultdict(int)})
    app = {"label": label}
    for line in read_lines(out):
        ev = json.loads(line)
        kind = ev["Event"]
        if kind == "SparkListenerApplicationStart":
            app["app_id"], app["start_ms"] = ev.get("App ID"), ev["Timestamp"]
        elif kind == "SparkListenerApplicationEnd":
            app["end_ms"] = ev["Timestamp"]
        elif kind == "SparkListenerExecutorAdded":
            execs[ev["Executor ID"]]["host"] = ev["Executor Info"]["Host"]
        elif kind == "SparkListenerStageCompleted":
            si = ev["Stage Info"]
            stages[si["Stage ID"]] = {
                "stage": si["Stage ID"], "name": si["Stage Name"].split(" at ")[0], "tasks": si["Number of Tasks"],
                "dur_s": round((si.get("Completion Time", 0) - si.get("Submission Time", 0)) / 1000, 1),
                "failure": si.get("Failure Reason", ""),
            }
        elif kind == "SparkListenerTaskEnd":
            ti, tm = ev["Task Info"], ev.get("Task Metrics") or {}
            tasks[ev["Stage ID"]].append((ti, tm))
            e = execs[ti["Executor ID"]]
            e["tasks"] += 1
            e["run_ms"] += tm.get("Executor Run Time", 0)
            e["cpu_ms"] += tm.get("Executor CPU Time", 0) / 1e6
        elif kind == "SparkListenerStageExecutorMetrics":
            e = execs[ev["Executor ID"]]
            for k, v in ev["Executor Metrics"].items():
                e["peak"][k] = max(e["peak"][k], v)

    rows = []
    for sid in sorted(stages):
        s = stages[sid]
        ts = tasks.get(sid, [])
        sm = lambda f: sum(f(tm) for _, tm in ts)  # noqa: E731
        by_exec = defaultdict(int)
        for ti, _ in ts:
            by_exec[ti["Executor ID"]] += 1
        s.update({
            "task_run_s": round(sm(lambda tm: tm.get("Executor Run Time", 0)) / 1000, 1),
            "task_cpu_s": round(sm(lambda tm: tm.get("Executor CPU Time", 0)) / 1e9, 1),
            "gc_s": round(sm(lambda tm: tm.get("JVM GC Time", 0)) / 1000, 1),
            "spill_mem_mib": round(sm(lambda tm: tm.get("Memory Bytes Spilled", 0)) / MiB),
            "spill_disk_mib": round(sm(lambda tm: tm.get("Disk Bytes Spilled", 0)) / MiB),
            "peak_exec_mem_task_mib": round(max([tm.get("Peak Execution Memory", 0) for _, tm in ts] or [0]) / MiB),
            "shuffle_write_mib": round(sm(lambda tm: tm.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0)) / MiB),
            "shuffle_read_mib": round(sm(lambda tm: tm.get("Shuffle Read Metrics", {}).get("Remote Bytes Read", 0)
                                         + tm.get("Shuffle Read Metrics", {}).get("Local Bytes Read", 0)) / MiB),
            "records_read": sm(lambda tm: tm.get("Input Metrics", {}).get("Records Read", 0)),
            "records_written": sm(lambda tm: tm.get("Output Metrics", {}).get("Records Written", 0)),
            "tasks_by_executor": " ".join(f"{k}:{v}" for k, v in sorted(by_exec.items())),
        })
        rows.append(s)

    erows = []
    for eid in sorted(execs):
        e = execs[eid]
        p = e["peak"]
        erows.append({
            "executor": eid, "host": e["host"], "tasks": e["tasks"],
            "run_s": round(e["run_ms"] / 1000, 1), "cpu_s": round(e["cpu_ms"] / 1000, 1),
            "peak_jvm_heap_mib": round(p["JVMHeapMemory"] / MiB),
            "peak_onheap_exec_mib": round(p["OnHeapExecutionMemory"] / MiB),
            "peak_onheap_storage_mib": round(p["OnHeapStorageMemory"] / MiB),
            "peak_rss_mib": round(p["ProcessTreeJVMRSSMemory"] / MiB),
        })

    if "start_ms" in app and "end_ms" in app:
        app["app_dur_s"] = round((app["end_ms"] - app["start_ms"]) / 1000, 1)
    app["spill_mem_mib"] = sum(r["spill_mem_mib"] for r in rows)
    app["spill_disk_mib"] = sum(r["spill_disk_mib"] for r in rows)

    for name, data in (("stages.csv", rows), ("executors.csv", erows)):
        if data:
            with (out / name).open("w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=list(data[0]))
                w.writeheader()
                w.writerows(data)
    (out / "app.json").write_text(json.dumps(app, indent=2), encoding="utf-8")
    return {"app": app, "stages": rows, "executors": erows}


if __name__ == "__main__":
    for lbl in sys.argv[1:]:
        r = parse(lbl)
        print(f"== {lbl}: {json.dumps(r['app'])}")
        for s in r["stages"]:
            print("  stage", {k: v for k, v in s.items() if k != "name"}, s["name"])
        for e in r["executors"]:
            print("  exec ", e)
