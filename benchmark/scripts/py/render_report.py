"""
Sinh README từ số đo (không viết số liệu bằng tay):
  python scripts/py/render_report.py --level 1M             -> level_1M/README.md
  python scripts/py/render_report.py --index 1M 3M 5M 7M 10M -> README.md (tổng, phần "Kết quả so sánh")
Phần nhận xét viết tay nằm giữa <!-- nhận xét:start --> và <!-- nhận xét:end --> được GIỮ NGUYÊN khi sinh lại.
README tổng: chỉ thay đoạn giữa <!-- auto:start --> và <!-- auto:end -->; phần còn lại (phương pháp, cách chạy) viết tay.
Lượt thử tối ưu o1: --opt 1M 3M -> chỉ thay / thêm mục 7 ở cuối README các mức (giữ <!-- tối ưu:start/end -->) ;
  --opt-index 1M 3M ... -> bảng theo mức giữa <!-- opt-index:start/end --> của README tổng.
"""
import argparse
import json
import os
import re

import pandas as pd

KEEP = re.compile(r"<!-- nhận xét:start -->.*?<!-- nhận xét:end -->", re.S)
AUTO = re.compile(r"<!-- auto:start -->.*?<!-- auto:end -->", re.S)
STAGE_VI = {"setup": "Tạo DB + bảng", "raw": "S1 Kafka → raw (Spark Structured Streaming)",
            "bronze_spark": "S2a raw → bronze (Spark)", "bronze_sql": "S2b raw → bronze (SQL, 3 lần)",
            "silver": "S3 silver", "gold": "S4 gold", "mart": "S5 mart", "serve": "S6 truy vấn dashboard",
            "dq": "Data quality (run_dq.sh all)"}


def n(x, d=0):
    if x is None or (isinstance(x, float) and x != x):
        return "–"
    return f"{x:,.{d}f}".replace(",", "_").replace(".", ",").replace("_", ".")


def keep_notes(path, default):
    if os.path.exists(path):
        m = KEEP.search(open(path, encoding="utf-8").read())
        if m:
            return m.group(0)
    return default


def rd(p):
    """CSV -> DataFrame; None nếu thiếu / rỗng (vd regression.csv khi mới có 1 mức)."""
    try:
        return pd.read_csv(p) if os.path.exists(p) and os.path.getsize(p) > 0 else None
    except pd.errors.EmptyDataError:
        return None


def level_readme(bench, L):
    D = os.path.join(bench, f"level_{L}")
    M = os.path.join(D, "metrics")
    s = json.load(open(os.path.join(M, "summary.json"), encoding="utf-8"))
    S = s["stages"]
    levels = json.load(open(os.path.join(bench, "data", "kafka_levels.json"), encoding="utf-8"))["levels"]
    lv = levels[L]
    out = [f"# Mức {L}: {n(s['product_messages'])} snapshot sản phẩm + {n(s['review_messages'])} review", "",
           f"> Sinh tự động bởi `scripts/py/render_report.py` từ `level_{L}/metrics/` (lượt `{s['run']}`). "
           "Số liệu không sửa tay; nhận xét viết ở cuối file.", "",
           f"Cắt từ topic benchmark tới `observed_at` ≤ **{lv['cut_observed_at'][:19].replace('T', ' ')}**. "
           f"Offset kết thúc theo partition: sản phẩm `{lv['product_end_offsets']}`, review `{lv['review_end_offsets']}`.", "",
           "## 1. Tổng quan các stage", "",
           "Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng "
           "bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).", "",
           "| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |",
           "|---|---:|---:|---:|---:|"]
    st = rd(os.path.join(M, "stages.csv"))
    tr = s.get("table_rows") or {}
    n_raw = (tr.get("raw_product_snapshot") or 0) + (tr.get("raw_user_review") or 0) or None
    n_brz = tr.get("bronze_product_snapshot")
    # đầu vào: raw = message của mức ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm
    inp = {"raw": s["product_messages"] + s["review_messages"], "bronze_spark": n_raw, "bronze_sql": n_raw,
           "silver": n_brz, "gold": n_brz, "mart": n_brz}
    med_sql = sum(((S.get("bronze_sql") or {}).get("median_s") or {}).values()) or None
    raw = S.get("raw", {})
    if st is not None:
        for _, r in st.iterrows():
            stg = r["stage"]
            rows = inp.get(stg)
            sec = med_sql if stg == "bronze_sql" and med_sql else r["seconds"]   # SQL chạy 3 lần -> dùng median
            thr = rows / sec if rows and sec else None
            out.append(f"| {STAGE_VI.get(stg, stg)} | {n(r['seconds'], 1)} | {n(rows)} | {n(thr)} | {int(r['exit'])} |")
    out += ["", "![Thời gian từng stage](charts/stages.png)", ""]

    # S1
    if raw:
        out += ["## 2. S1 Kafka → raw: throughput, consumer lag, processing latency", "",
                "| | Sản phẩm | Review |", "|---|---:|---:|"]

        def g(k, key, d=0, f=1):
            v = raw.get(k, {}).get(key)
            return n(v / f if v is not None else None, d)
        for lab, key, d, f in (("Thời gian job (s)", "seconds", 1, 1), ("Throughput (message của mức / s)", "rows_per_s", 0, 1),
                               ("Số batch có dữ liệu", "batches", 0, 1), ("Lag lúc bắt đầu (message)", "lag_start", 0, 1),
                               ("Batch p50 (s)", "batch_ms_p50", 2, 1000), ("Batch p95 (s)", "batch_ms_p95", 2, 1000),
                               ("Batch p99 (s)", "batch_ms_p99", 2, 1000), ("Tỉ trọng addBatch", "addBatch_share", 3, 1),
                               ("State dedup cuối (dòng)", "state_rows_end", 0, 1), ("State dedup cuối (MiB RAM)", "state_mem_mb_end", 1, 1)):
            out.append(f"| {lab} | {g('product', key, d, f)} | {g('review', key, d, f)} |")
        out += ["", "- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).",
                "- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.",
                "- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup "
                "theo state RocksDB và ghi JDBC vào ClickHouse.", "",
                "![Lag](charts/raw_lag.png)", "", "![Latency batch](charts/raw_batch_latency.png)", "",
                "![Throughput](charts/raw_throughput.png)", ""]
        cnt = os.path.join(D, "raw", "stage.log")
        if os.path.exists(cnt):
            tail = [ln for ln in open(cnt, encoding="utf-8", errors="replace").read().splitlines()
                    if ln.startswith("raw_")][-2:]
            if tail:
                out += ["Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):", "", "```", *tail, "```", ""]

    # S2
    if S.get("bronze_spark") or S.get("bronze_sql"):
        out += ["## 3. S2 raw → bronze: Spark và SQL", "", "| | Spark (s) | SQL median (s) | SQL nhanh hơn |",
                "|---|---:|---:|---:|"]
        med = (S.get("bronze_sql") or {}).get("median_s") or {}
        for k, lab in (("product", "Sản phẩm"), ("review", "Review")):
            a = (S.get("bronze_spark", {}).get(k) or {}).get("seconds")
            b = med.get(k)
            out.append(f"| {lab} | {n(a, 1)} | {n(b, 2)} | {n(a / b, 1) + '×' if a and b else '–'} |")
        out += ["", f"Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): "
                f"**{(S.get('bronze_sql') or {}).get('parity') or 'chưa đo'}**.", "",
                "![Spark vs SQL](charts/bronze_spark_vs_sql.png)", ""]

    # S3-S5
    sf = rd(os.path.join(M, "sql_files.csv"))
    if sf is not None:
        rr = rd(os.path.join(D, "bronze_sql", "runs.csv"))
        nrun = int(rr.iloc[:, 0].max()) if rr is not None and len(rr) else 1
        out += ["## 4. S2b–S5 (SQL trong ClickHouse): từng file", "",
                f"Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy {nrun} lần); "
                "\"truy vấn phụ\" = TRUNCATE, đếm dòng, fingerprint parity.", "",
                "| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |",
                "|---|---|---:|---:|---:|---:|---:|---:|"]
        for stg in ("bronze_sql", "silver", "gold", "mart"):
            g = sf[(sf["stage"] == stg) & ((sf["duration_s"] >= 0.005) | (sf["read_rows"] > 0))].copy()
            fp = os.path.join(D, stg, "files.csv")          # files.csv không có header: file,ms
            fc = pd.read_csv(fp, header=None) if os.path.exists(fp) and os.path.getsize(fp) else None
            order = [f"{x}.sql" for x in fc.iloc[:, 0]] if fc is not None and len(fc) else []
            if stg == "bronze_sql":
                order = ["load_bronze_product_snapshot.sql", "load_bronze_review_snapshot.sql"]
            g["o"] = [order.index(f) if f in order else len(order) for f in g["file"]]
            for _, r in g.sort_values(["o", "file"]).iterrows():
                k = nrun if stg == "bronze_sql" and r["file"] != "(jdbc/khác)" else 1
                fname = "truy vấn phụ" if r["file"] == "(jdbc/khác)" else f"`{r['file']}`"
                out.append(f"| {stg} | {fname} | {n(r['duration_s'] / k, 2)} | {n(r['read_rows'] / k)} | "
                           f"{n(r['written_rows'] / k)} | {n(r['peak_mem_mb'])} | {n(r['cpu_s'] / k, 1)} | "
                           f"{n(r['spill_mb'] / k)} |")
        out += ["", "Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là "
                "thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).", "",
                "![Loader](charts/loaders.png)", ""]

    # tài nguyên
    rs = rd(os.path.join(M, "resources_summary.csv"))
    if rs is not None:
        out += ["## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)", "",
                "| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |",
                "|---|---|---:|---:|---:|---:|"]
        for _, r in rs.iterrows():
            if r["container"] in ("clickhouse_server", "spark_master", "spark_worker_1", "spark_worker_2", "kafka_1"):
                out.append(f"| {r['stage']} | {r['container']} | {n(r['cpu_mean'])} | {n(r['cpu_p95'])} | "
                           f"{n(r['mem_peak_mb'])} | {n(r['win_free_min_mb'])} |")
        out += ["", "![Tài nguyên](charts/resources.png)", ""]

    if S.get("serve"):
        sv = S["serve"]
        out += ["## 6. Truy vấn dashboard", "",
                f"{sv.get('queries')} truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). "
                f"p50 **{n((sv.get('p50_s') or 0) * 1000)} ms**, p95 **{n((sv.get('p95_s') or 0) * 1000)} ms**, "
                f"chậm nhất {n((sv.get('max_s') or 0) * 1000)} ms, lỗi {sv.get('errors')}.", "",
                "![Latency dashboard](charts/serve_latency.png)", ""]

    path = os.path.join(D, "README.md")
    out += ["## Nhận xét", "", keep_notes(path, "<!-- nhận xét:start -->\n_(viết tay)_\n<!-- nhận xét:end -->"), ""]
    blk = opt_block(bench, L, open(path, encoding="utf-8").read() if os.path.exists(path) else "")
    if blk:                       # mục 7 (lượt thử tối ưu o1) luôn ở cuối file
        out += [blk]
    open(path, "w", encoding="utf-8").write("\n".join(out))
    print("viết", path)


STEP_ORDER = ["raw_product", "raw_review", "bronze_spark", "bronze_sql", "silver", "gold", "mart", "end_to_end"]
STEP_VI = {"raw_product": "S1 Kafka → raw: sản phẩm (Spark)", "raw_review": "S1 Kafka → raw: review (Spark)",
           "bronze_spark": "S2a raw → bronze (Spark)", "bronze_sql": "S2b raw → bronze (SQL, 1 lần)",
           "silver": "S3 silver", "gold": "S4 gold", "mart": "S5 mart", "end_to_end": "Kafka → mart (S1 + S2b + S3–S5)"}


def step_sort(idx):
    return sorted(idx, key=lambda x: STEP_ORDER.index(x) if x in STEP_ORDER else len(STEP_ORDER))


def index_readme(bench, levels):
    path = os.path.join(bench, "README.md")
    df = rd(os.path.join(bench, "comparison", "summary.csv"))
    reg = rd(os.path.join(bench, "comparison", "regression.csv"))
    blk = ["<!-- auto:start -->", "_Đoạn này sinh tự động bởi `scripts/py/render_report.py --index`._", ""]
    if df is not None:
        piv = df.pivot_table(index="step", columns="level", values="seconds").reindex(columns=levels)
        piv = piv.reindex(step_sort(piv.index))
        blk += ["### Thời gian từng bước (giây)", "",
                "Cột *s / 1 triệu message* = hệ số góc hồi quy tuyến tính thời gian theo số message sản phẩm của mức; "
                "R² gần 1 = tăng tuyến tính.", "", "| Bước | " + " | ".join(levels) + " | s / 1 triệu message | R² |",
                "|---|" + "---:|" * (len(levels) + 2)]
        rg = reg.set_index("step") if reg is not None and len(reg) else pd.DataFrame()
        for step, r in piv.iterrows():
            b = rg.loc[step, "s_per_1M_product_msgs"] if step in rg.index else None
            r2 = rg.loc[step, "r2"] if step in rg.index else None
            blk.append(f"| {STEP_VI.get(step, step)} | " + " | ".join(n(r[L], 1) for L in levels) +
                       f" | {n(b, 1)} | {n(r2, 3)} |")
        thr = df.pivot_table(index="step", columns="level", values="rows_per_s").reindex(columns=levels)
        thr = thr.reindex(step_sort(thr.index))
        blk += ["", "### Throughput (dòng đầu vào / giây)", "", "| Bước | " + " | ".join(levels) + " |",
                "|---|" + "---:|" * len(levels)]
        for step, r in thr.iterrows():
            blk.append(f"| {STEP_VI.get(step, step)} | " + " | ".join(n(r[L]) for L in levels) + " |")
    blk += [""] + [f"![{c}](comparison/charts/{c}.png)\n" for c in
                   ("cmp_seconds_vs_size", "cmp_throughput", "cmp_end_to_end", "cmp_lag", "cmp_batch_latency",
                    "cmp_bronze_spark_sql", "cmp_memory_spill", "cmp_serve_latency")
                   if os.path.exists(os.path.join(bench, "comparison", "charts", c + ".png"))]
    blk += ["Chi tiết từng mức: " + " · ".join(f"[{L}](level_{L}/README.md)" for L in levels), "", "<!-- auto:end -->"]
    text = "\n".join(blk)
    if os.path.exists(path) and AUTO.search(open(path, encoding="utf-8").read()):
        cur = open(path, encoding="utf-8").read()
        open(path, "w", encoding="utf-8").write(AUTO.sub(lambda _: text, cur))
    else:
        open(path, "w", encoding="utf-8").write("# Load test pipeline theo tầng\n\n## Kết quả so sánh\n\n" + text +
                                                "\n\n## Nhận xét\n\n<!-- nhận xét:start -->\n_(viết tay)_\n<!-- nhận xét:end -->\n")
    print("viết", path)


OPT = re.compile(r"\n*<!-- opt:start -->.*?<!-- opt:end -->\n*", re.S)
KEEP_OPT = re.compile(r"<!-- tối ưu:start -->.*?<!-- tối ưu:end -->", re.S)
OPT_INDEX = re.compile(r"<!-- opt-index:start -->.*?<!-- opt-index:end -->", re.S)
OPT_STEP = {"raw": "Kafka → raw", "bronze": "raw → bronze Spark"}
OPT_KIND = {"product": "sản phẩm", "review": "review"}


def _opt_rows(bench, L):
    p = os.path.join(bench, f"level_{L}", "opt", "summary.json")
    if not os.path.exists(p):
        return None
    s = json.load(open(p, encoding="utf-8"))
    return s if any(r["variant"] != "r1" for r in s["rows"]) else None


def _x(r):
    return f"**×{n(r['speedup'], 2)}**" if r["variant"] != "r1" and r.get("speedup") else "–"


def opt_block(bench, L, cur_text=""):
    """Mục 'Thử tối ưu loader Spark' (lượt o1) ở cuối README của mức; None nếu mức chưa chạy o1."""
    s = _opt_rows(bench, L)
    if not s:
        return None
    rows = s["rows"]

    def pick(layer, kind, vs):
        return [r for v in vs for r in rows if r["layer"] == layer and r["kind"] == kind and r["variant"] == v]

    out = ["<!-- opt:start -->", f"## 7. Thử tối ưu loader Spark (lượt o1, {s['generated'][:10]})", "",
           f"_Sinh tự động bởi `scripts/py/render_report.py --opt {L}` từ `opt/summary.json` "
           "(chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. "
           "Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._", "",
           "Năm cách thử, theo phân tích nguyên nhân chậm ở README tổng (mục 5.2 và 5.3):", "",
           "| # | Tầng | Thay đổi so với r1 |", "|---|---|---|",
           "| 1 | bronze | JDBC `batchsize` 20.000 dòng / INSERT (r1 không đặt → 1.000) |",
           "| 2 | bronze | đọc JDBC thành 2 partition: `predicates` `cityHash64(url_id) % 2 = 0 / 1` (r1: 1 partition = 1 task) |",
           "| 3 | raw | `maxOffsetsPerTrigger` 300k sản phẩm / 150k review (r1: 100k / 50k) |",
           "| 4 | raw | RocksDB changelog checkpointing: mỗi batch chỉ ghi file changelog, snapshot tải lên nền "
           "(r1: mỗi batch đồng bộ toàn bộ file SST lên checkpoint trên bind mount) |",
           "| 5 | raw | bỏ `dropDuplicates` (không shuffle, không state store), bronze vẫn loại trùng theo "
           "`idempotency_key`; kèm `minPartitions` 6 để 3 partition Kafka chia đều cho 2 core |", "",
           "Giới hạn gặp khi đo: driver ClickHouse JDBC 0.8.3 dựng cả batch INSERT thành **một chuỗi SQL** trong heap "
           "executor (`PreparedStatementImpl.executeBatch` → `StringBuilder`). Với executor 500m, INSERT 50.000 dòng "
           "(~1,2 KB / dòng) bị `OutOfMemoryError` (lượt R3 đầu tiên, 02/12). Vì vậy bronze dùng 20.000, còn các biến thể raw "
           "giữ mỗi INSERT ≤ 25.000 dòng như r1 (r1: 100k / 4 task = 25k).", "",
           "Cấu hình đo ở mọi mức: **RA** = cách 3 + 4 (raw vẫn loại trùng như r1), **RB** = cách 3 + 5 "
           "(raw giữ bản lặp), **B12** = cách 1 + 2 (đọc raw của RA, giống đầu vào bronze của r1).", "",
           "### 7.1 Kết quả", ""]
    has_same = any(r.get("speedup_sameday") for r in rows)
    if has_same:
        out += ["*So với cùng ngày* = chia cho cấu hình r1 chạy lại trong cùng lượt o1 (R0 / R0b / B0, xem 7.4): "
                "loại được độ lệch giữa ngày đo r1 (29/11) và ngày đo o1.", ""]
    out += ["| Bước | Dữ liệu | Cấu hình | Giây | Nhanh hơn r1 | " + ("So với cùng ngày | " if has_same else "")
            + "Dòng / s | Kiểm tra |", "|---|---|---|---:|---:|" + ("---:|" if has_same else "") + "---:|---|"]
    for layer, vs in (("raw", ["r1", "RA", "RB"]), ("bronze", ["r1", "B12"])):
        for k in ("product", "review"):
            for r in pick(layer, k, vs):
                sd = (f"×{n(r['speedup_sameday'], 2)} | " if r.get("speedup_sameday") and r["variant"] != "r1"
                      else "– | ") if has_same else ""
                out.append(f"| {OPT_STEP[layer]} | {OPT_KIND[k]} | {r['label']}: {r['config']} | {n(r['seconds'], 1)} "
                           f"| {_x(r)} | {sd}{n(r['rows_per_s'])} | {r['check']} |")
    if os.path.exists(os.path.join(bench, f"level_{L}", "charts", "opt_speedup.png")):
        out += ["", "![r1 so với tối ưu](charts/opt_speedup.png)"]

    raw = [r for r in rows if r["layer"] == "raw"]
    out += ["", "### 7.2 Thời gian đi đâu: Kafka → raw", "",
            "Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. "
            "*Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.", "",
            "| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge "
            "| RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    for r in sorted(raw, key=lambda r: (r["kind"] != "product", ["r1", "R0", "R0b", "R3", "R4", "R5", "R5p", "RA", "RB"]
                                         .index(r["variant"]))):
        out.append(f"| {OPT_KIND[r['kind']]} | {r['variant']} | {n(r.get('batches'))} "
                   f"| {n(r.get('batch_p50_s'), 1)} / {n(r.get('batch_p95_s'), 1)} "
                   f"| {n(r.get('inserts'))} / {n(r.get('insert_server_s'), 1)} | {n(r.get('new_parts'))} / {n(r.get('merges'))} "
                   f"| {n(r.get('state_commit_s'), 1)} / {n(r.get('rocksdb_filesync_s'), 1)} / {n(r.get('rocksdb_changelog_s'), 1)} "
                   f"| {n(r.get('task_run_s'))} / {n(r.get('task_cpu_s'))} / {n(r.get('gc_s'))} / {n(r.get('shuffle_write_s'))} "
                   f"| {n(r.get('checkpoint_mb'))} |")
    br = [r for r in rows if r["layer"] == "bronze"]
    out += ["", "### 7.3 Thời gian đi đâu: raw → bronze Spark", "",
            "| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) "
            "| Task: số / chạy / CPU / GC (s) |", "|---|---|---:|---:|---:|---:|"]
    for r in sorted(br, key=lambda r: (r["kind"] != "product", ["r1", "B0", "B1", "B2", "B12"].index(r["variant"]))):
        per = r["insert_rows"] / r["inserts"] if r.get("inserts") else None
        out.append(f"| {OPT_KIND[r['kind']]} | {r['variant']} | {n(r.get('inserts'))} / {n(r.get('insert_server_s'), 1)} "
                   f"| {n(per)} | {n(r.get('new_parts'))} / {n(r.get('merges'))} / {n(r.get('merge_s'), 1)} "
                   f"| {n(r.get('tasks'))} / {n(r.get('task_run_s'))} / {n(r.get('task_cpu_s'))} / {n(r.get('gc_s'))} |")

    abl = [r for r in rows if r["kind"] == "product" and r["variant"] in ("R0", "R0b", "R3", "R4", "R5", "R5p", "B0", "B1", "B2")]
    if abl:
        only_base = all(r["variant"] in ("R0", "R0b", "B0") for r in abl)
        out += ["", "### 7.4 " + ("Mốc cùng ngày: r1 chạy lại (sản phẩm)" if only_base
                                  else "Tách tác động từng cách (sản phẩm)"), "",
                ("R0 = cấu hình r1 chạy lại sau RA / RB / B12 trong cùng lượt o1, để tách độ lệch giữa hai ngày đo khỏi "
                 "tác động của các cách tối ưu. Cột *so với cùng ngày* chia cho R0." if only_base else
                 "Mỗi biến thể chỉ đổi một chỗ so với r1. R0 / R0b / B0 = cấu hình r1 chạy lại cùng ngày với các biến thể "
                 "(R0 đầu lượt, R0b sau các biến thể raw), để thấy độ lệch giữa hai ngày đo. Cột *so với cùng ngày* "
                 "chia cho trung bình của các lượt chạy lại đó."), "",
                "| Bước | Biến thể | Cấu hình | Giây | Nhanh hơn r1 | So với cùng ngày | Kiểm tra |",
                "|---|---|---|---:|---:|---:|---|"]
        for layer, vs in (("raw", ["r1", "R0", "R0b", "R3", "R4", "R5", "R5p", "RA", "RB"]),
                          ("bronze", ["r1", "B0", "B1", "B2", "B12"])):
            for r in pick(layer, "product", vs):
                sd = f"×{n(r['speedup_sameday'], 2)}" if r.get("speedup_sameday") and r["variant"] != "r1" else "–"
                out.append(f"| {OPT_STEP[layer]} | {r['label']} | {r['config']} | {n(r['seconds'], 1)} | {_x(r)} "
                           f"| {sd} | {r['check']} |")
        if os.path.exists(os.path.join(bench, f"level_{L}", "charts", "opt_ablation.png")):
            out += ["", "![Tách tác động từng cách](charts/opt_ablation.png)"]

    oks = [r for r in rows if r["variant"] != "r1"]
    bad = [f"{r['layer']} {r['kind']} {r['variant']}: {r['check']}" for r in oks if not r["check"].startswith("OK")]
    retry = [r for r in oks if r.get("failed_inserts") or r.get("failed_tasks")]
    free = [r.get("min_win_free_mb") for r in oks if r.get("min_win_free_mb")]
    wmem = [r.get("peak_worker_mem_mb") for r in oks if r.get("peak_worker_mem_mb")]
    out += ["", "### 7.5 Kiểm tra đúng đắn và tài nguyên", "",
            "- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức "
            "(gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.",
            "- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.",
            f"- Kết quả: {'mọi biến thể đạt' if not bad else 'CÓ LỖI: ' + '; '.join(bad)}."
            + (" Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission "
               "denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã "
               "xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập "
               "`idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt "
               "này gồm cả phần chạy lại:" if retry else ""),
            *[f"  - {OPT_STEP[r['layer']]} {OPT_KIND[r['kind']]} {r['variant']}: "
              f"{r.get('failed_inserts') or 0} INSERT lỗi, {r.get('failed_tasks') or 0} lần task hỏng "
              f"(~{n(r.get('failed_task_s') or 0, 1)} s task bị phí)" for r in retry],
            f"- RAM trống của Windows thấp nhất {n(min(free)) if free else '–'} MB ; RAM đỉnh của một Spark worker "
            f"{n(max(wmem)) if wmem else '–'} MB (giới hạn 1.024 MB).", "",
            "#### Nhận xét", ""]
    m = KEEP_OPT.search(cur_text or "")
    out += [m.group(0) if m else "<!-- tối ưu:start -->\n_(viết tay)_\n<!-- tối ưu:end -->", "", "<!-- opt:end -->", ""]
    return "\n".join(out)


def opt_readme(bench, L):
    """Chỉ thay / thêm mục o1 ở cuối README của mức, không đụng phần còn lại."""
    path = os.path.join(bench, f"level_{L}", "README.md")
    cur = open(path, encoding="utf-8").read()
    blk = opt_block(bench, L, cur)
    if blk is None:
        print(f"{L}: chưa có level_{L}/opt/summary.json — bỏ qua")
        return
    open(path, "w", encoding="utf-8").write(OPT.sub("\n", cur).rstrip("\n") + "\n\n" + blk)
    print("viết", path, "(mục 7)")


def opt_index(bench, levels):
    """Bảng tốc độ theo mức vào README tổng, giữa <!-- opt-index:start --> và <!-- opt-index:end -->."""
    path = os.path.join(bench, "README.md")
    cur = open(path, encoding="utf-8").read()
    if not OPT_INDEX.search(cur):
        print("README tổng chưa có <!-- opt-index:start/end --> — bỏ qua")
        return
    data = {L: _opt_rows(bench, L) for L in levels}
    levels = [L for L in levels if data[L]]
    blk = ["<!-- opt-index:start -->", "_Sinh tự động bởi `scripts/py/render_report.py --opt-index`. "
           "Ô = giây r1 → giây sau tối ưu (×nhanh hơn)._", "",
           "| Bước | Cấu hình | " + " | ".join(levels) + " |", "|---|---|" + "---:|" * len(levels)]
    for layer, k, v in (("raw", "product", "RA"), ("raw", "product", "RB"), ("raw", "review", "RA"),
                        ("raw", "review", "RB"), ("bronze", "product", "B12"), ("bronze", "review", "B12")):
        cells, cfg = [], ""
        for L in levels:
            r = [x for x in data[L]["rows"] if x["layer"] == layer and x["kind"] == k and x["variant"] == v]
            if r:
                r = r[0]
                cfg = cfg or f"{r['label']}: {r['config']}"
                cells.append(f"{n(r['r1_seconds'])} → {n(r['seconds'])} (×{n(r['speedup'], 2)})")
            else:
                cells.append("–")
        blk.append(f"| {OPT_STEP[layer]} {OPT_KIND[k]} | {cfg} | " + " | ".join(cells) + " |")
    blk += ["", "Chi tiết, chi phí từng phần và kiểm tra đúng đắn: mục 7 cuối README từng mức — "
            + " · ".join(f"[{L}](level_{L}/README.md)" for L in levels), "",
            "<!-- opt-index:end -->"]
    open(path, "w", encoding="utf-8").write(OPT_INDEX.sub(lambda _: "\n".join(blk), cur))
    print("viết", path, "(bảng o1)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--level")
    ap.add_argument("--index", nargs="+")
    ap.add_argument("--opt", nargs="+", help="chỉ thay / thêm mục 7 (lượt o1) ở cuối README các mức này")
    ap.add_argument("--opt-index", nargs="+", help="bảng o1 theo mức trong README tổng")
    ap.add_argument("--bench-dir", default=".")
    a = ap.parse_args()
    if a.level:
        level_readme(a.bench_dir, a.level)
    if a.index:
        index_readme(a.bench_dir, a.index)
    for L in a.opt or []:
        opt_readme(a.bench_dir, L)
    if a.opt_index:
        opt_index(a.bench_dir, a.opt_index)


if __name__ == "__main__":
    main()
