"""Gom số đo lượt thử tối ưu o1 của 1 mức (kèm r1 làm mốc) -> level_<L>/opt/{variants.csv, summary.json}.
  python benchmark/scripts/py/collect_opt.py --level 1M [--bench-dir benchmark]
Chạy bằng python của máy (cần `zstandard` để đọc event log Spark), chỉ dùng thư viện chuẩn ngoài gói đó.
Nguồn:
  - Spark  : docker_mount/spark_standalone/spark_master/metrics/bench/{o1/<L>/<biến thể>, r1/<L>}/
             raw_<kind>_summary.json, raw_<kind>_progress.jsonl, bronze_spark_<kind>_summary.json, eventlog_*
  - ClickHouse: level_<L>/opt/<stage>/{query_log,part_log}.csv (o1) ; level_<L>/{raw,bronze_spark}/ (r1)
"""
import argparse
import csv
import datetime
import json
import os
import re
import sys

from eventlog_tasks import summarize

RAW_VARIANTS = ["R0", "R3", "R4", "R5", "R5p", "R0b", "RA", "RB"]
BRONZE_VARIANTS = ["B0", "B1", "B2", "B12"]
RAW_T = {"product": "raw_product_snapshot", "review": "raw_user_review"}
BRONZE_T = {"product": "bronze_product_snapshot", "review": "bronze_user_review"}
RAW_LABEL = {"r1": "r1 (gốc)", "R0": "R0 = r1 chạy lại", "R0b": "R0b = r1 chạy lại lần 2", "R3": "R3: cách 3", "R4": "R4: cách 4", "R5": "R5: cách 5",
             "R5p": "R5p: cách 5 + minPartitions", "RA": "RA: cách 3 + 4", "RB": "RB: cách 3 + 5"}
BRONZE_LABEL = {"r1": "r1 (gốc)", "B0": "B0 = r1 chạy lại", "B1": "B1: cách 1", "B2": "B2: cách 2",
                "B12": "B12: cách 1 + 2"}


def jload(p):
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else None


def rows_csv(p, delim=","):
    return list(csv.DictReader(open(p, encoding="utf-8"), delimiter=delim)) if os.path.exists(p) else []


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def mem_mb(s):
    m = re.match(r"\s*([\d.]+)\s*([KMG]i?B)", s or "")
    if not m:
        return None
    return float(m.group(1)) * {"KiB": 1 / 1024, "KB": 1 / 1000, "MiB": 1, "MB": 1, "GiB": 1024, "GB": 1000}[m.group(2)]


def dir_mb(d):
    tot = 0
    for root, _, files in os.walk(d):
        for f in files:
            try:
                tot += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return round(tot / 2 ** 20, 1) if tot else None


def ch_stats(stage_dir, table):
    """INSERT vào bảng (số lần, tổng thời gian phía server, số dòng) + part mới / merge của bảng trong cửa sổ stage."""
    q = [r for r in rows_csv(os.path.join(stage_dir, "query_log.csv"))
         if r.get("query_kind") == "Insert" and r.get("query_head", "").startswith(f"INSERT INTO {table} ")
         and r.get("type") == "QueryFinish"]
    bad = [r for r in rows_csv(os.path.join(stage_dir, "query_log.csv"))
           if r.get("query_kind") == "Insert" and r.get("query_head", "").startswith(f"INSERT INTO {table} ")
           and r.get("type") == "ExceptionWhileProcessing"]
    p = [r for r in rows_csv(os.path.join(stage_dir, "part_log.csv")) if r.get("table") == table]
    merges = [r for r in p if r["event_type"] == "MergeParts"]
    return {"inserts": len(q),
            "insert_server_s": round(sum(float(r["query_duration_ms"]) for r in q) / 1e3, 1),
            "insert_rows": sum(int(r["written_rows"]) for r in q),
            "insert_cpu_s": round(sum(float(r["cpu_us"] or 0) for r in q) / 1e6, 1),
            "failed_inserts": len(bad),
            "new_parts": sum(1 for r in p if r["event_type"] == "NewPart"),
            "merges": len(merges), "merge_s": round(sum(float(r["duration_ms"]) for r in merges) / 1e3, 1)}


def resources(stage_dir):
    r = rows_csv(os.path.join(stage_dir, "resources.csv"))
    free = [int(x["win_free_mb"]) for x in r if (x.get("win_free_mb") or "").strip().isdigit()]
    wmem = [mem_mb(x["mem_usage"]) for x in r if x["container"].startswith("spark_worker")]
    return {"min_win_free_mb": min(free) if free else None,
            "peak_worker_mem_mb": round(max(m for m in wmem if m), 0) if any(wmem) else None}


def progress(jsonl):
    """Thời lượng batch + tổng chi phí state store RocksDB (cộng mọi partition, mọi batch)."""
    dur, commit, fsync, chlog, zipf = [], 0, 0, 0, 0
    if not os.path.exists(jsonl):
        return {}
    for ln in open(jsonl, encoding="utf-8"):
        e = json.loads(ln)
        if not e.get("num_input_rows"):
            continue
        dur.append((e.get("duration_ms") or {}).get("triggerExecution", 0) / 1e3)
        for s in e.get("state") or []:
            commit += s.get("commitTimeMs", 0)
            cm = s.get("customMetrics") or {}
            fsync += cm.get("rocksdbCommitFileSyncLatencyMs", 0)
            chlog += cm.get("rocksdbChangeLogWriterCommitLatencyMs", 0)
            zipf += cm.get("rocksdbSaveZipFilesLatencyMs", 0)
    return {"batches": len(dur), "batch_p50_s": round(pct(dur, 50), 1) if dur else None,
            "batch_p95_s": round(pct(dur, 95), 1) if dur else None,
            "state_commit_s": round(commit / 1e3, 1), "rocksdb_filesync_s": round(fsync / 1e3, 1),
            "rocksdb_changelog_s": round(chlog / 1e3, 1), "rocksdb_zip_s": round(zipf / 1e3, 1)}


def task_stats(evdir):
    if not os.path.isdir(evdir):
        return {}
    try:
        s = summarize(evdir)
    except Exception as ex:  # event log dở dang / thiếu zstandard: bỏ qua phần task, không chặn cả báo cáo
        return {"eventlog_error": str(ex)[:200]}
    return {"tasks": int(s.get("tasks", 0)), "task_run_s": round(s.get("run_s", 0), 1),
            "task_cpu_s": round(s.get("cpu_s", 0), 1), "gc_s": round(s.get("gc_s", 0), 1),
            "shuffle_write_s": round(s.get("shuffle_write_s", 0), 1),
            "failed_tasks": int(s.get("failed_tasks", 0)), "failed_task_s": round(s.get("failed_wall_s", 0), 1)}


def vint(n):
    return f"{n:,}".replace(",", ".")


def checks_tsv(sd):
    """checks.tsv của một stage o1 -> {bảng: dòng}."""
    return {r["table"]: r for r in rows_csv(os.path.join(sd, "checks.tsv"), delim="	")}


def bronze_check(parity, ck):
    if parity == "r1":
        return "r1"
    if ck:   # kiểm tra theo bảng (từ lượt 3M): OK = trùng r1 ; OK_RETRY = trùng r1 sau khi bỏ dòng lặp nguyên văn
        if ck["ok"] == "OK_RETRY":
            return (f"OK* (+{vint(int(ck['rows']) - int(ck['distinct_rows']))} dòng lặp: {ck['failed_inserts']} INSERT "
                    "lỗi tạm thời, Spark chạy lại task)")
        return ck["ok"]
    return "OK" if parity.startswith("PARITY OK") else parity


def raw_config(s):
    if not s:
        return ""
    c = [f"{s['max_offsets'] // 1000}k/batch", "dedup RocksDB" if s.get("dedup", True) else "không dedup"]
    if s.get("changelog"):
        c.append("changelog")
    if s.get("min_partitions"):
        c.append(f"minPartitions {s['min_partitions']}")
    if s.get("jdbc_batchsize") and s["jdbc_batchsize"] != 50000:
        c.append(f"INSERT ≤ {s['jdbc_batchsize'] // 1000}k dòng")
    return ", ".join(c)


def bronze_config(s):
    if not s:
        return ""
    return f"batchsize {s.get('batchsize') or 1000}, {s.get('partitions') or 1} partition đọc"


def main():
    sys.stdout.reconfigure(encoding="utf-8")   # console Windows (cp1252) không in được tiếng Việt
    ap = argparse.ArgumentParser()
    ap.add_argument("--level", required=True)
    ap.add_argument("--bench-dir", default=os.path.join(os.path.dirname(__file__), "..", ".."))
    a = ap.parse_args()
    L, B = a.level, os.path.abspath(a.bench_dir)
    MET = os.path.join(B, "..", "docker_mount", "spark_standalone", "spark_master", "metrics", "bench")
    CK = os.path.join(B, "..", "docker_mount", "spark_standalone", "spark_master", "checkpoints", "bench")
    LD, OD = os.path.join(B, f"level_{L}"), os.path.join(B, f"level_{L}", "opt")
    out = []

    # ---------------------------------------------------------------- raw
    for v in ["r1"] + RAW_VARIANTS:
        sd = os.path.join(LD, "raw") if v == "r1" else os.path.join(OD, f"raw_{v}")
        if v != "r1" and not os.path.exists(os.path.join(sd, "DONE")):
            continue
        md = os.path.join(MET, "r1", L) if v == "r1" else os.path.join(MET, "o1", L, v)
        checks = {r["table"]: r for r in csv.DictReader(open(os.path.join(sd, "checks.tsv"), encoding="utf-8"),
                                                         delimiter="\t")} if v != "r1" else {}
        cks = {r["kind"]: r for r in csv.DictReader(open(os.path.join(sd, "ck_size.tsv"), encoding="utf-8"),
                                                    delimiter="\t")} if v != "r1" else {}
        for k in ("product", "review"):
            s = jload(os.path.join(md, f"raw_{k}_summary.json"))
            if not s:
                continue
            ev = os.path.join(MET, "r1", L, f"eventlog_raw_{k}_r1_{L}") if v == "r1" else \
                os.path.join(MET, "o1", L, f"eventlog_raw_{k}_o1_{L}_{v}")
            if v == "r1":
                ck_mb = dir_mb(os.path.join(CK, f"r1_{L}_raw_{k}_ck"))
                check = "r1"
            else:
                kb = (cks.get(k) or {}).get("checkpoint_kb") or ""
                ck_mb = round(int(kb) / 1024, 1) if kb.isdigit() else None
                ck = checks.get(RAW_T[k]) or {}
                check = ck.get("ok", "")
                if check == "OK_RETRY":   # dòng lặp do task chạy lại sau INSERT lỗi tạm thời (rename trên bind mount)
                    check = (f"OK* (+{vint(int(ck['rows']) - int(ck['expected_rows']))} dòng lặp: "
                             f"{ck.get('failed_inserts')} INSERT lỗi tạm thời, Spark chạy lại task)")
            row = {"level": L, "layer": "raw", "kind": k, "variant": v, "label": RAW_LABEL[v], "config": raw_config(s),
                   "seconds": s["seconds"], "rows": s["level_messages"],
                   "rows_per_s": round(s["level_messages"] / s["seconds"], 1), "check": check, "checkpoint_mb": ck_mb}
            row.update(progress(os.path.join(md, f"raw_{k}_progress.jsonl")))
            row.update(ch_stats(sd, RAW_T[k]))
            row.update(task_stats(ev))
            if v != "r1":
                row.update(resources(sd))
            out.append(row)

    # ---------------------------------------------------------------- bronze
    for v in ["r1"] + BRONZE_VARIANTS:
        sd = os.path.join(LD, "bronze_spark") if v == "r1" else os.path.join(OD, f"bronze_{v}")
        if v != "r1" and not os.path.exists(os.path.join(sd, "DONE")):
            continue
        md = os.path.join(MET, "r1", L) if v == "r1" else os.path.join(MET, "o1", L, v)
        parity = "r1" if v == "r1" else (open(os.path.join(sd, "parity.txt"), encoding="utf-8").read().strip()
                                          if os.path.exists(os.path.join(sd, "parity.txt")) else "")
        for k in ("product", "review"):
            s = jload(os.path.join(md, f"bronze_spark_{k}_summary.json"))
            if not s:
                continue
            ev = os.path.join(MET, "r1", L, f"eventlog_bronze_{k}_r1_{L}") if v == "r1" else \
                os.path.join(MET, "o1", L, f"eventlog_bronze_{k}_o1_{L}_{v}")
            st = ch_stats(sd, BRONZE_T[k])
            row = {"level": L, "layer": "bronze", "kind": k, "variant": v, "label": BRONZE_LABEL[v],
                   "config": bronze_config(s), "seconds": s["seconds"], "rows": st["insert_rows"],
                   "rows_per_s": round(st["insert_rows"] / s["seconds"], 1) if s["seconds"] else None,
                   "check": bronze_check(parity, checks_tsv(sd).get(BRONZE_T[k]) if v != "r1" else None)}
            row.update(st)
            row.update(task_stats(ev))
            if v != "r1":
                row.update(resources(sd))
            out.append(row)

    # tốc độ so với r1 cùng tầng + cùng loại dữ liệu
    base = {(r["layer"], r["kind"]): r["seconds"] for r in out if r["variant"] == "r1"}
    # mốc cùng ngày (phần tách tác động ở 1M): trung bình các lượt chạy lại cấu hình r1 (R0, R0b / B0)
    same = {}
    for r in out:
        if r["variant"] in ("R0", "R0b", "B0"):
            same.setdefault((r["layer"], r["kind"]), []).append(r["seconds"])
    for r in out:
        b = base.get((r["layer"], r["kind"]))
        r["r1_seconds"] = b
        r["speedup"] = round(b / r["seconds"], 2) if b and r["seconds"] else None
        sd = same.get((r["layer"], r["kind"]))
        r["sameday_seconds"] = round(sum(sd) / len(sd), 2) if sd else None
        r["speedup_sameday"] = round(sum(sd) / len(sd) / r["seconds"], 2) if sd and r["seconds"] else None
    os.makedirs(OD, exist_ok=True)
    cols = []
    for r in out:
        cols += [c for c in r if c not in cols]
    with open(os.path.join(OD, "variants.csv"), "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(out)
    stage_secs = {}
    for name in sorted(os.listdir(OD)):
        t = rows_csv(os.path.join(OD, name, "timing.csv"))
        if t:
            stage_secs[name] = float(t[-1]["seconds"])
    summ = {"level": L, "run": "o1", "generated": datetime.datetime.now().strftime("%Y-%m-%d %H:%M"),
            "stage_seconds": stage_secs, "rows": out,
            "all_checks_ok": all(r["check"] == "r1" or r["check"].startswith("OK") for r in out)}
    json.dump(summ, open(os.path.join(OD, "summary.json"), "w", encoding="utf-8"), indent=1, ensure_ascii=False)
    print(f"{L}: {len(out)} dòng -> {os.path.relpath(OD, B)}/variants.csv ; kiểm tra đúng đắn: "
          f"{'OK' if summ['all_checks_ok'] else 'CÓ LỖI'}")
    for r in out:
        print(f"  {r['layer']:6} {r['kind']:7} {r['variant']:4} {r['seconds']:8.1f} s  x{r['speedup'] or 0:<5} {r['config']}")


if __name__ == "__main__":
    main()
