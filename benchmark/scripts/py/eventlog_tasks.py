"""Tóm tắt task-level metrics từ event log Spark 4 (nén zstd): CPU thật so với thời gian chạy của task.
  python eventlog_tasks.py <eventlog_dir> [--per-stage]
Dùng như module: summarize(dir) -> {"app_s", "tasks", "run_s", "cpu_s", "gc_s", "shuffle_write_s", ...}
Cần gói `zstandard` (có trong python conda của máy; image bench-tools không có -> chạy ngoài container)."""
import io
import json
import pathlib
import sys
from collections import defaultdict


def _lines(d):
    import zstandard
    for f in sorted(pathlib.Path(d).rglob("events_*")):
        with f.open("rb") as fh:
            if f.suffix == ".zstd":
                yield from io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(fh), encoding="utf-8")
            else:
                yield from io.TextIOWrapper(fh, encoding="utf-8")


def summarize(d, per_stage=False):
    """Cộng dồn metrics của mọi task (hoặc theo stage nếu per_stage). Thời gian tính bằng giây."""
    agg = defaultdict(lambda: defaultdict(float))
    stages, execs = {}, {}
    app_start = app_end = None
    for ln in _lines(d):
        e = json.loads(ln)
        ev = e["Event"]
        if ev == "SparkListenerApplicationStart":
            app_start = e["Timestamp"]
        elif ev == "SparkListenerApplicationEnd":
            app_end = e["Timestamp"]
        elif ev == "SparkListenerExecutorAdded":
            execs[e["Executor ID"]] = e["Executor Info"]["Host"]
        elif ev == "SparkListenerStageCompleted":
            si = e["Stage Info"]
            stages[si["Stage ID"]] = (si["Stage Name"][:60], si["Number of Tasks"])
        elif ev == "SparkListenerTaskEnd":
            ti, m = e["Task Info"], e.get("Task Metrics") or {}
            a = agg[e["Stage ID"] if per_stage else "ALL"]
            a["tasks"] += 1
            if (e.get("Task End Reason") or {}).get("Reason", "Success") != "Success":
                # lần chạy task hỏng (vd. INSERT lỗi tạm thời) -> Spark chạy lại task: thời gian này là phần bị phí
                a["failed_tasks"] += 1
                a["failed_wall_s"] += (ti["Finish Time"] - ti["Launch Time"]) / 1e3
            a["wall_s"] += (ti["Finish Time"] - ti["Launch Time"]) / 1e3
            a["run_s"] += m.get("Executor Run Time", 0) / 1e3
            a["cpu_s"] += m.get("Executor CPU Time", 0) / 1e9
            a["gc_s"] += m.get("JVM GC Time", 0) / 1e3
            a["deser_s"] += m.get("Executor Deserialize Time", 0) / 1e3
            sr = m.get("Shuffle Read Metrics") or {}
            sw = m.get("Shuffle Write Metrics") or {}
            a["shuffle_fetch_wait_s"] += sr.get("Fetch Wait Time", 0) / 1e3
            a["shuffle_write_s"] += sw.get("Shuffle Write Time", 0) / 1e9
            a["shuffle_write_mb"] += sw.get("Shuffle Bytes Written", 0) / 2 ** 20
            a["spill_disk_mb"] += m.get("Disk Bytes Spilled", 0) / 2 ** 20
            a["out_records"] += (m.get("Output Metrics") or {}).get("Records Written", 0)
            a["exec_" + str(ti["Executor ID"]) + "_run_s"] += m.get("Executor Run Time", 0) / 1e3
    out = {"app_s": round((app_end - app_start) / 1e3, 2) if app_start and app_end else None,
           "executors": execs}
    if per_stage:
        out["stages"] = {k: {"name": stages.get(k, ("", 0))[0], **{n: round(v, 3) for n, v in a.items()}}
                         for k, a in sorted(agg.items())}
    else:
        out.update({n: round(v, 3) for n, v in agg["ALL"].items()})
    return out


if __name__ == "__main__":
    print(json.dumps(summarize(sys.argv[1], "--per-stage" in sys.argv), indent=1, ensure_ascii=False))
