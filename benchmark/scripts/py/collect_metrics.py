"""
Gom số đo thô của 1 mức -> level_<L>/metrics/*.csv + summary.json (đầu vào của make_charts / render_report).
  python scripts/py/collect_metrics.py --level 1M [--run r1]          (trong container bench, cwd benchmark/)
Nguồn: level_<L>/<stage>/{timing.csv,resources.csv,query_log.csv,part_log.csv,files.csv,runs.csv,serve/queries.csv}
       + docker_mount/spark_standalone/spark_master/metrics/bench/<run>/<L>/{raw_*_progress.jsonl,*_summary.json}
"""
import argparse
import glob
import json
import os
import re

import numpy as np
import pandas as pd

STAGES = ["setup", "raw", "bronze_spark", "bronze_sql", "silver", "gold", "mart", "serve", "dq"]
DUR_KEYS = ["latestOffset", "getBatch", "queryPlanning", "addBatch", "walCommit", "commitOffsets", "triggerExecution"]


def mem_mb(s):
    """'412.3MiB / 1GiB' -> 412.3"""
    m = re.match(r"\s*([\d.]+)\s*([KMG]i?B)", str(s))
    if not m:
        return np.nan
    v, u = float(m.group(1)), m.group(2)
    return v / 1024 if u.startswith("K") else v * 1024 if u.startswith("G") else v


def pct(x, p):
    x = np.asarray(x, float)
    x = x[~np.isnan(x)]
    return float(np.percentile(x, p)) if len(x) else np.nan


def raw_batches(jsonl, kind):
    rows = []
    for ln in open(jsonl, encoding="utf-8"):
        r = json.loads(ln)
        d = r.get("duration_ms") or {}
        st = (r.get("state") or [{}])
        st = st[0] if st else {}
        cm = st.get("customMetrics") or {}
        rows.append({"kind": kind, "wall_ms": r["wall_ms"], "batch_id": r["batch_id"], "rows": r["num_input_rows"],
                     "level_lag": r["level_lag"], "processed_rows_per_s": r.get("processed_rows_per_s"),
                     **{f"ms_{k}": d.get(k) for k in DUR_KEYS},
                     "state_rows": st.get("numRowsTotal"), "state_mem_bytes": st.get("memoryUsedBytes"),
                     "state_updated": st.get("numRowsUpdated"), "state_dropped_dups": st.get("numRowsDroppedByWatermark"),
                     "rocksdb_sst_bytes": cm.get("rocksdbTotalSizeOfSstFiles") or cm.get("rocksdbSstFileSize"),
                     "rocksdb_commit_ms": cm.get("rocksdbCommitCompactLatency")})
    df = pd.DataFrame(rows)
    return df[df["rows"] > 0].copy() if len(df) else df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--level", required=True)
    ap.add_argument("--run", default="r1")
    ap.add_argument("--bench-dir", default=".")
    a = ap.parse_args()
    LD = os.path.join(a.bench_dir, f"level_{a.level}")
    MD = os.path.join(a.bench_dir, "..", "docker_mount", "spark_standalone", "spark_master", "metrics", "bench",
                      a.run, a.level)
    OUT = os.path.join(LD, "metrics")
    os.makedirs(OUT, exist_ok=True)
    levels = json.load(open(os.path.join(a.bench_dir, "data", "kafka_levels.json"), encoding="utf-8"))["levels"]
    lv = levels[a.level]
    summ = {"level": a.level, "run": a.run, "product_messages": lv["product_messages"],
            "review_messages": lv["review_messages"], "stages": {}}

    # ---- thời gian từng stage
    st_rows = []
    for st in STAGES:
        f = os.path.join(LD, st, "timing.csv")
        if os.path.exists(f):
            t = pd.read_csv(f).iloc[0].to_dict()
            st_rows.append(t)
            summ["stages"][st] = {"seconds": float(t["seconds"]), "exit": int(t["exit"])}
    stages = pd.DataFrame(st_rows)
    stages.to_csv(os.path.join(OUT, "stages.csv"), index=False)

    # ---- tài nguyên theo stage (docker stats ~5 s)
    res = []
    for st in STAGES:
        f = os.path.join(LD, st, "resources.csv")
        if not os.path.exists(f) or os.path.getsize(f) < 50:
            continue
        r = pd.read_csv(f, header=0, names=["ts_ms", "container", "cpu_pct", "mem_usage", "win_free_mb"],
                        on_bad_lines="skip")
        r["cpu"] = pd.to_numeric(r["cpu_pct"].astype(str).str.rstrip("%"), errors="coerce")
        r["mem_mb"] = r["mem_usage"].map(mem_mb)
        r["stage"] = st
        r.to_csv(os.path.join(OUT, f"resources_{st}.csv"), index=False)
        for c, g in r.groupby("container"):
            res.append({"stage": st, "container": c, "cpu_mean": g["cpu"].mean(), "cpu_p95": pct(g["cpu"], 95),
                        "mem_peak_mb": g["mem_mb"].max(), "win_free_min_mb": pd.to_numeric(g["win_free_mb"], errors="coerce").min()})
    pd.DataFrame(res).to_csv(os.path.join(OUT, "resources_summary.csv"), index=False)

    # ---- S1 raw: batch, lag, latency
    for kind in ("product", "review"):
        f = os.path.join(MD, f"raw_{kind}_progress.jsonl")
        if not os.path.exists(f):
            continue
        b = raw_batches(f, kind)
        b.to_csv(os.path.join(OUT, f"raw_{kind}_batches.csv"), index=False)
        s = json.load(open(os.path.join(MD, f"raw_{kind}_summary.json"))) if os.path.exists(
            os.path.join(MD, f"raw_{kind}_summary.json")) else {}
        te = b["ms_triggerExecution"].astype(float) if len(b) else pd.Series(dtype=float)
        summ["stages"].setdefault("raw", {})[kind] = {
            "seconds": s.get("seconds"), "batches": int(len(b)), "input_rows": int(b["rows"].sum()) if len(b) else 0,
            "rows_per_s": s.get("rows_per_s"),
            "batch_ms_p50": pct(te, 50), "batch_ms_p95": pct(te, 95), "batch_ms_p99": pct(te, 99),
            "addBatch_share": float(b["ms_addBatch"].sum() / te.sum()) if len(b) and te.sum() else None,
            "state_rows_end": float(b["state_rows"].iloc[-1]) if len(b) and b["state_rows"].notna().any() else None,
            "state_mem_mb_end": float(b["state_mem_bytes"].iloc[-1]) / 2 ** 20 if len(b) and b["state_mem_bytes"].notna().any() else None,
            # lag lúc bắt đầu = số message CỦA MỨC (không dùng rows của batch đầu: batch có thể đọc dư ngoài mức)
            "lag_start": s.get("level_messages") or (int(b["level_lag"].iloc[0] + b["rows"].iloc[0]) if len(b) else None)}

    # ---- số dòng sau raw / bronze (đầu vào của stage kế tiếp)
    rows = {}
    f = os.path.join(LD, "raw", "stage.log")
    if os.path.exists(f):
        for ln in open(f, encoding="utf-8", errors="replace"):
            p = ln.rstrip("\n").split("\t")
            if len(p) == 3 and p[0].startswith("raw_") and p[1].isdigit():
                rows[p[0]] = int(p[1])
    for st in ("bronze_sql", "bronze_spark"):
        f = os.path.join(LD, st, "fingerprint.tsv")
        if os.path.exists(f):
            for ln in open(f, encoding="utf-8"):
                p = ln.rstrip("\n").split("\t")
                if len(p) == 3 and p[1].isdigit():
                    rows[p[0]] = int(p[1])
            break
    summ["table_rows"] = rows

    # ---- câu SQL theo file (query_log): thời gian, dòng đọc / ghi, RAM, CPU, spill
    q_all = []
    for st in STAGES:
        f = os.path.join(LD, st, "query_log.csv")
        if os.path.exists(f) and os.path.getsize(f) > 0:
            q = pd.read_csv(f, encoding_errors="replace")   # query_head cũ (left theo byte) có thể vỡ UTF-8
            q["stage"] = st
            q_all.append(q)
    if q_all:
        q = pd.concat(q_all, ignore_index=True)
        q = q[q["type"] == "QueryFinish"]
        q["file"] = q["log_comment"].fillna("").str.split("|").str[-1].replace("", "(jdbc/khác)")
        agg = q.groupby(["stage", "file"]).agg(queries=("query_duration_ms", "size"),
                                               duration_s=("query_duration_ms", lambda x: x.sum() / 1000),
                                               read_rows=("read_rows", "sum"), written_rows=("written_rows", "sum"),
                                               peak_mem_mb=("memory_usage", lambda x: x.max() / 2 ** 20),
                                               cpu_s=("cpu_us", lambda x: x.sum() / 1e6),
                                               spill_mb=("spill_bytes", lambda x: x.sum() / 2 ** 20)).reset_index()
        agg.to_csv(os.path.join(OUT, "sql_files.csv"), index=False)
        for st, g in agg.groupby("stage"):
            summ["stages"].setdefault(st, {}).update({
                "sql_duration_s": float(g["duration_s"].sum()), "read_rows": int(g["read_rows"].sum()),
                "written_rows": int(g["written_rows"].sum()), "peak_mem_mb": float(g["peak_mem_mb"].max()),
                "cpu_s": float(g["cpu_s"].sum()), "spill_mb": float(g["spill_mb"].sum())})

    # ---- bronze SQL: các lần chạy (median) + parity
    f = os.path.join(LD, "bronze_sql", "runs.csv")
    if os.path.exists(f):
        r = pd.read_csv(f, names=["run", "kind", "ms"])
        summ["stages"].setdefault("bronze_sql", {})["median_s"] = {k: float(g["ms"].median() / 1000)
                                                                   for k, g in r.groupby("kind")}
        p = os.path.join(LD, "bronze_sql", "parity.txt")
        summ["stages"]["bronze_sql"]["parity"] = open(p).read().strip() if os.path.exists(p) else None
    for kind in ("product", "review"):
        f = os.path.join(MD, f"bronze_spark_{kind}_summary.json")
        if os.path.exists(f):
            summ["stages"].setdefault("bronze_spark", {})[kind] = json.load(open(f))

    # ---- loader từng file (silver / gold / mart)
    for st in ("silver", "gold", "mart"):
        f = os.path.join(LD, st, "files.csv")
        if os.path.exists(f):
            r = pd.read_csv(f, names=["file", "ms"])
            summ["stages"].setdefault(st, {})["files_s"] = {k: v / 1000 for k, v in zip(r["file"], r["ms"])}

    # ---- phục vụ dashboard
    f = os.path.join(LD, "serve", "queries.csv")
    if os.path.exists(f):
        s = pd.read_csv(f)
        ok = s[s["error"].isna()]
        per_q = ok.groupby(["scenario", "qid", "title"])["seconds"].agg(p50="median", p95=lambda x: pct(x, 95),
                                                                          max="max").reset_index()
        per_q.to_csv(os.path.join(OUT, "serve_queries.csv"), index=False)
        summ["stages"].setdefault("serve", {}).update({
            "queries": int(per_q["qid"].nunique()), "errors": int(s["error"].notna().sum()),
            "p50_s": pct(ok["seconds"], 50), "p95_s": pct(ok["seconds"], 95), "max_s": float(ok["seconds"].max())})

    json.dump(summ, open(os.path.join(OUT, "summary.json"), "w", encoding="utf-8"), indent=1, ensure_ascii=False,
              default=lambda x: None if isinstance(x, float) and np.isnan(x) else x)
    print(json.dumps({k: v for k, v in summ["stages"].items() if k in ("raw", "bronze_sql")}, ensure_ascii=False)[:800])


if __name__ == "__main__":
    main()
