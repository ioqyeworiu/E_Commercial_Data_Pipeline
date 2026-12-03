"""
Biểu đồ benchmark (PNG) từ số đo đã gom bởi collect_metrics.py.
  python scripts/py/make_charts.py --level 1M            -> level_1M/charts/*.png
  python scripts/py/make_charts.py --compare 1M 3M 5M     -> comparison/charts/*.png + comparison/summary.csv
  python scripts/py/make_charts.py --opt 1M 3M            -> level_<L>/charts/opt_*.png (lượt thử tối ưu o1)
Quy ước (skill dataviz): 1 trục y / biểu đồ (2 đại lượng khác thang -> 2 panel riêng), màu chuỗi theo thứ tự slot
cố định gắn với THỰC THỂ (product luôn slot 1, review slot 2; mỗi container / stage một slot cố định), chữ dùng mực chữ.
"""
import argparse
import json
import os

import numpy as np
import pandas as pd

from vizstyle import AXIS, GRID, INK, INK2, SERIES, fig, plt, save, subtitle, count_fmt, vn

VN_FMT = plt.FuncFormatter(lambda x, _=None: vn(x))

KIND_COLOR = {"product": SERIES[0], "review": SERIES[1]}
KIND_VI = {"product": "snapshot sản phẩm", "review": "review"}
CONTAINERS = ["clickhouse_server", "spark_master", "spark_worker_1", "spark_worker_2", "kafka_1"]
CONT_COLOR = dict(zip(CONTAINERS, SERIES))
STAGE_VI = {"setup": "setup", "raw": "Kafka→raw (Spark)", "bronze_spark": "raw→bronze Spark",
            "bronze_sql": "raw→bronze SQL ×3", "silver": "silver", "gold": "gold", "mart": "mart",
            "serve": "dashboard", "dq": "DQ"}
STAGE_ORDER = list(STAGE_VI)
STAGE_CODE = {"raw": "S1", "bronze_spark": "S2a", "bronze_sql": "S2b", "silver": "S3", "gold": "S4", "mart": "S5",
              "serve": "S6", "dq": "DQ"}
# màu cố định theo bước (dùng chung cho mọi biểu đồ so sánh)
STEP_COLOR = {"raw_product": SERIES[0], "raw_review": SERIES[1], "bronze_spark": SERIES[2], "bronze_sql": SERIES[3],
              "silver": SERIES[4], "gold": SERIES[5], "mart": SERIES[6]}
STEP_VI = {"raw_product": "Kafka→raw sản phẩm", "raw_review": "Kafka→raw review", "bronze_spark": "bronze Spark",
           "bronze_sql": "bronze SQL (median)", "silver": "silver", "gold": "gold", "mart": "mart"}
DUR_GROUPS = [("addBatch", ["ms_addBatch"], "addBatch (xử lý + ghi ClickHouse)"),
              ("read", ["ms_latestOffset", "ms_getBatch"], "đọc offset / batch Kafka"),
              ("plan", ["ms_queryPlanning"], "lập kế hoạch"),
              ("commit", ["ms_walCommit", "ms_commitOffsets"], "ghi WAL / commit checkpoint")]


def rd(path):
    """CSV -> DataFrame; None nếu thiếu / rỗng (vd regression.csv khi mới có 1 mức)."""
    try:
        return pd.read_csv(path) if os.path.exists(path) and os.path.getsize(path) > 0 else None
    except pd.errors.EmptyDataError:
        return None


def lvl_msgs(name):
    return float(name[:-1]) * (1e6 if name.endswith("M") else 1e3)


# ------------------------------------------------------------------------------------------- từng mức
def raw_panels(M, out, L, summ):
    data = {k: rd(os.path.join(M, f"raw_{k}_batches.csv")) for k in ("product", "review")}
    data = {k: d for k, d in data.items() if d is not None and len(d)}
    if not data:
        return
    for k, d in data.items():
        t0 = d["wall_ms"].iloc[0] - d["ms_triggerExecution"].iloc[0]
        d["t_s"] = (d["wall_ms"] - t0) / 1000
    # 1) lag xả backlog
    f, axs = plt.subplots(1, len(data), figsize=(5.2 * len(data), 3.8), squeeze=False)
    for ax, (k, d) in zip(axs[0], data.items()):
        lag0 = int((summ["stages"].get("raw", {}).get(k) or {}).get("lag_start") or d["level_lag"].iloc[0] + d["rows"].iloc[0])
        ax.plot(np.r_[0, d["t_s"]], np.r_[lag0, d["level_lag"]], color=KIND_COLOR[k], marker="o", markersize=4)
        ax.set_title(f"Lag {KIND_VI[k]}")
        ax.set_xlabel("giây từ lúc job bắt đầu đọc")
        ax.set_ylabel("message của mức chưa xử lý")
        ax.set_ylim(bottom=0)
        ax.yaxis.set_major_formatter(plt.FuncFormatter(count_fmt))
        tend = float(d["t_s"].iloc[-1])
        # góc trên bên phải luôn trống (lag đi từ trên trái xuống dưới phải) -> chú thích không đè lên đường
        ax.text(0.98, 0.95, f"hết lag sau {vn(tend)} s", transform=ax.transAxes, ha="right", va="top",
                color=INK2, fontsize=9)
    f.suptitle(f"[{L}] Consumer lag khi xả backlog Kafka → raw", x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "raw_lag.png"))
    # 2) thành phần thời lượng batch (xếp chồng)
    f, axs = plt.subplots(1, len(data), figsize=(5.2 * len(data), 3.8), squeeze=False)
    for ax, (k, d) in zip(axs[0], data.items()):
        x = np.arange(len(d))
        bottom = np.zeros(len(d))
        for i, (_, cols, lab) in enumerate(DUR_GROUPS):
            v = d[cols].fillna(0).sum(axis=1).to_numpy() / 1000
            ax.bar(x, v, bottom=bottom, color=SERIES[i], width=0.8, label=lab, edgecolor="white", linewidth=0.6)
            bottom += v
        ax.set_title(f"Thời lượng batch: {KIND_VI[k]}")
        ax.set_xlabel("batch có dữ liệu (thứ tự)")
        ax.set_ylabel("giây")
        p95 = np.percentile(d["ms_triggerExecution"] / 1000, 95)
        ax.axhline(p95, color=INK2, linewidth=1, linestyle="--")
        ax.text(len(d) - 0.5, p95, f" p95 {vn(p95, 1)} s", color=INK2, fontsize=8, va="bottom", ha="right")
        if len(d) <= 20:
            ax.set_xticks(range(len(d)))
        else:
            ax.xaxis.set_major_locator(plt.MaxNLocator(integer=True))
        ax.set_xlim(-0.6, len(d) - 0.4)
    h, lab = axs[0][0].get_legend_handles_labels()
    f.legend(h, lab, loc="lower center", ncol=4, fontsize=8, bbox_to_anchor=(0.5, -0.06))
    f.suptitle(f"[{L}] Processing latency từng micro-batch (trigger 10 s; batch 0 gồm cả khởi động JDBC / RocksDB)",
               x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "raw_batch_latency.png"))
    # 3) throughput theo batch
    f, axs = plt.subplots(1, len(data), figsize=(5.2 * len(data), 3.6), squeeze=False)
    for ax, (k, d) in zip(axs[0], data.items()):
        thr = d["rows"] / (d["ms_triggerExecution"] / 1000)
        ax.plot(d["t_s"], thr, color=KIND_COLOR[k], marker="o", markersize=4)
        ax.set_title(f"Throughput: {KIND_VI[k]}")
        ax.set_xlabel("giây từ lúc job bắt đầu đọc")
        ax.set_ylabel("dòng / giây (trong batch)")
        ax.yaxis.set_major_formatter(plt.FuncFormatter(count_fmt))
        ax.set_ylim(bottom=0)
    f.suptitle(f"[{L}] Throughput Kafka → raw theo batch", x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "raw_throughput.png"))


def stage_chart(M, out, L):
    st = rd(os.path.join(M, "stages.csv"))
    if st is None:
        return
    st = st[st["stage"] != "setup"].copy()
    st["o"] = st["stage"].map(STAGE_ORDER.index)
    st = st.sort_values("o", ascending=False)
    f, ax = fig(7.5, 0.45 * len(st) + 1.4)
    ax.barh([STAGE_VI[s] for s in st["stage"]], st["seconds"], color=SERIES[0], height=0.6)
    for y, v in enumerate(st["seconds"]):
        ax.text(v, y, f" {vn(v)} s", va="center", color=INK, fontsize=9)
    ax.set_title(f"[{L}] Thời gian từng stage")
    ax.set_xlabel("giây (wall clock)")
    ax.grid(axis="y", visible=False)
    ax.set_xlim(right=st["seconds"].max() * 1.18)
    save(f, os.path.join(out, "stages.png"))


def loaders_chart(M, out, L, summ):
    rows = []
    for stg, c in (("silver", SERIES[4]), ("gold", SERIES[5]), ("mart", SERIES[6])):
        for fn, s in (summ["stages"].get(stg, {}).get("files_s") or {}).items():
            rows.append((stg, fn.replace("load_", "").replace(".sql", ""), s, c))
    if not rows:
        return
    rows = rows[::-1]
    f, ax = fig(7.8, 0.28 * len(rows) + 1.4)
    ax.barh(range(len(rows)), [r[2] for r in rows], color=[r[3] for r in rows], height=0.7)
    ax.set_yticks(range(len(rows)), [r[1] for r in rows], fontsize=8)
    for y, r in enumerate(rows):
        ax.text(r[2], y, f" {vn(r[2], 1)}", va="center", color=INK2, fontsize=7.5)
    ax.grid(axis="y", visible=False)
    from matplotlib.patches import Patch
    ax.legend(handles=[Patch(color=c, label=s) for s, c in (("silver", SERIES[4]), ("gold", SERIES[5]),
                                                              ("mart", SERIES[6]))], loc="upper right")
    ax.set_xlim(right=max(r[2] for r in rows) * 1.12)
    ax.set_title(f"[{L}] Thời gian từng loader SQL (silver → gold → mart)")
    ax.set_xlabel("giây")
    save(f, os.path.join(out, "loaders.png"))


def bronze_chart(out, L, summ):
    sp = summ["stages"].get("bronze_spark", {})
    sq = (summ["stages"].get("bronze_sql", {}) or {}).get("median_s") or {}
    kinds = [k for k in ("product", "review") if k in sp or k in sq]
    if not kinds:
        return
    # mỗi loại dữ liệu 1 panel, thang riêng: review nhỏ hơn sản phẩm ~20× nên chung trục thì cột review không đọc được
    f, axs = plt.subplots(1, len(kinds), figsize=(4.2 * len(kinds), 3.6), squeeze=False)
    names = ["Spark\n(JDBC 1 partition)", "SQL trong\nClickHouse"]
    for ax, k in zip(axs[0], kinds):
        a, b = sp.get(k, {}).get("seconds", np.nan), sq.get(k, np.nan)
        ax.bar([0, 1], [a, b], 0.6, color=[SERIES[2], SERIES[3]])
        for xi, v, dg in ((0, a, 0), (1, b, 1)):
            if not np.isnan(v):
                ax.text(xi, v, f"{vn(v, dg)} s", ha="center", va="bottom", fontsize=9, color=INK)
        ax.set_xticks([0, 1], names, fontsize=9)
        ax.set_ylabel("giây")
        ax.set_ylim(top=np.nanmax([a, b]) * 1.15)
        ax.grid(axis="x", visible=False)
        sub = f"SQL nhanh {vn(a / b, 1)}×" if a and b and not np.isnan(a) and not np.isnan(b) else ""
        ax.set_title(f"{KIND_VI[k].capitalize()}: {sub}", fontsize=10)
    par = (summ["stages"].get("bronze_sql", {}) or {}).get("parity")
    f.suptitle(f"[{L}] raw → bronze: Spark vs SQL (SQL = median 3 lần)"
               + (f" · parity nội dung: {par}" if par else ""), x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "bronze_spark_vs_sql.png"))


def resources_chart(M, out, L):
    """CPU / RAM từng container. Các stage có thể chạy cách nhau (chạy lại) -> ghép liền nhau trên trục 'phút
    trong pipeline', mỗi stage là một đoạn riêng (không nối đường qua khoảng nghỉ giữa 2 stage)."""
    frames = [rd(os.path.join(M, f"resources_{s}.csv")) for s in STAGE_ORDER]
    frames = [x for x in frames if x is not None and len(x)]
    if not frames:
        return
    r = pd.concat(frames, ignore_index=True)
    r = r[r["container"].isin(CONTAINERS)]
    st = rd(os.path.join(M, "stages.csv"))
    st = st[st["stage"].isin(set(r["stage"]))].copy()
    st["o"] = st["stage"].map(STAGE_ORDER.index)
    st = st.sort_values("o")
    st["dur_min"] = (st["end_ms"] - st["start_ms"]) / 60000
    st["off_min"] = st["dur_min"].cumsum() - st["dur_min"]
    off = dict(zip(st["stage"], zip(st["off_min"], st["start_ms"])))
    r["t_min"] = [off[s][0] + (t - off[s][1]) / 60000 for s, t in zip(r["stage"], r["ts_ms"])]
    total = float(st["dur_min"].sum()) or 1.0
    f, axs = plt.subplots(2, 1, figsize=(9, 6), sharex=True)
    for ax, col, lab in ((axs[0], "mem_mb", "RAM (MiB)"), (axs[1], "cpu", "CPU (% của 1 core)")):
        for i, (_, x) in enumerate(st.iterrows()):
            a0, b0 = x["off_min"], x["off_min"] + x["dur_min"]
            if i % 2 == 0:
                ax.axvspan(a0, b0, color=GRID, alpha=0.5, linewidth=0)
            if ax is axs[0] and x["stage"] != "setup":
                # stage rộng: tên đầy đủ ; stage hẹp: mã ngắn (giải nghĩa ở nhãn trục x), so le 2 tầng để khỏi chồng chữ
                wide = x["dur_min"] / total > 0.15
                slab = STAGE_VI.get(x["stage"], x["stage"]).split(" (")[0] if wide else STAGE_CODE.get(x["stage"], "")
                ax.text((a0 + b0) / 2, 1.01 if wide or i % 2 == 0 else 1.075, slab, transform=ax.get_xaxis_transform(),
                        ha="center", va="bottom", fontsize=7, color=INK2)
        for c in CONTAINERS:
            g = r[r["container"] == c]
            for k, (stg, gs) in enumerate(g.groupby("stage")):
                ax.plot(gs["t_min"], gs[col], color=CONT_COLOR[c], linewidth=1.4, label=c if k == 0 else None)
        ax.set_ylabel(lab)
        ax.set_ylim(bottom=0)
    axs[1].set_xlabel("phút trong pipeline (các stage ghép liền nhau; vùng xám xen kẽ = từng stage)\n"
                      "S1 Kafka→raw · S2a bronze Spark · S2b bronze SQL ×3 · S3 silver · S4 gold · S5 mart · "
                      "S6 dashboard · DQ data quality")
    axs[0].legend(loc="upper left", ncol=3, fontsize=8, bbox_to_anchor=(0, -0.02))
    f.suptitle(f"[{L}] Tài nguyên container theo stage", x=0.01, ha="left", fontweight="bold", color=INK, y=1.02)
    f.tight_layout()
    save(f, os.path.join(out, "resources.png"))


def serve_chart(M, out, L):
    s = rd(os.path.join(M, "serve_queries.csv"))
    if s is None or not len(s):
        return
    s = s.sort_values("p95").reset_index(drop=True)
    f, ax = fig(7.8, 0.2 * len(s) + 1.4)
    y = np.arange(len(s))
    ax.hlines(y, s["p50"] * 1000, s["p95"] * 1000, color=AXIS, linewidth=2)
    ax.plot(s["p50"] * 1000, y, "o", color=SERIES[0], markersize=5, label="p50")
    ax.plot(s["p95"] * 1000, y, "o", color=SERIES[1], markersize=5, label="p95")
    # mỗi truy vấn đo ở 2 kịch bản (toàn sàn / lọc 1 danh mục) -> ghi kịch bản vào nhãn để khỏi trùng mã
    sc = s["scenario"] if "scenario" in s else pd.Series(["all"] * len(s))
    ax.set_yticks(y, [f"{q}" if c == "all" else f"{q} · dm" for q, c in zip(s["qid"], sc)], fontsize=7)
    ax.set_xscale("log")
    # axes rất cao -> subtitle() (đặt theo tỉ lệ trục) đè lên tiêu đề ; ghi chú để ở nhãn trục x
    ax.set_xlabel("ms (thang log)\nmỗi lượt chạy 3 lần, không cache ; '· dm' = cùng truy vấn khi lọc 1 danh mục cấp 1")
    ax.set_ylim(-0.8, len(s) - 0.2)
    ax.grid(axis="y", visible=False)
    ax.legend(loc="lower right")
    nq = s["qid"].nunique()
    ax.set_title(f"[{L}] Latency dashboard: {nq} truy vấn, {len(s)} lượt đo")
    save(f, os.path.join(out, "serve_latency.png"))


def level_charts(bench, L):
    M = os.path.join(bench, f"level_{L}", "metrics")
    out = os.path.join(bench, f"level_{L}", "charts")
    os.makedirs(out, exist_ok=True)
    summ = json.load(open(os.path.join(M, "summary.json"), encoding="utf-8"))
    raw_panels(M, out, L, summ)
    stage_chart(M, out, L)
    loaders_chart(M, out, L, summ)
    bronze_chart(out, L, summ)
    resources_chart(M, out, L)
    serve_chart(M, out, L)
    print(f"{L}: {sorted(os.listdir(out))}")


# ------------------------------------------------------------------------------------------- so sánh
def step_rows(summ):
    """1 dòng / bước: thời gian, số dòng đầu vào, throughput."""
    S = summ["stages"]
    n_p, n_r = summ["product_messages"], summ["review_messages"]
    raw = S.get("raw", {})
    # đầu vào giống README từng mức: raw = message ; bronze = dòng raw ; silver / gold / mart = dòng bronze sản phẩm
    tr = summ.get("table_rows") or {}
    n_raw = (tr.get("raw_product_snapshot") or 0) + (tr.get("raw_user_review") or 0) or n_p + n_r
    n_brz = tr.get("bronze_product_snapshot") or n_p
    out = {}
    for k, n in (("product", n_p), ("review", n_r)):
        if k in raw and raw[k].get("seconds"):
            out[f"raw_{k}"] = (raw[k]["seconds"], n)
    if S.get("bronze_spark"):
        sec = sum(v.get("seconds", 0) for k, v in S["bronze_spark"].items() if isinstance(v, dict) and "seconds" in v)
        if sec:
            out["bronze_spark"] = (sec, n_raw)
    med = (S.get("bronze_sql") or {}).get("median_s")
    if med:
        out["bronze_sql"] = (sum(med.values()), n_raw)
    for st in ("silver", "gold", "mart"):
        if st in S and S[st].get("files_s"):
            out[st] = (sum(S[st]["files_s"].values()), n_brz)
    return out


def compare(bench, levels):
    out = os.path.join(bench, "comparison", "charts")
    os.makedirs(out, exist_ok=True)
    summ = {L: json.load(open(os.path.join(bench, f"level_{L}", "metrics", "summary.json"), encoding="utf-8"))
            for L in levels}
    rows = []
    for L, s in summ.items():
        for step, (sec, n) in step_rows(s).items():
            rows.append({"level": L, "product_messages": s["product_messages"], "step": step, "seconds": sec,
                         "input_rows": n, "rows_per_s": n / sec if sec else np.nan})
    df = pd.DataFrame(rows)
    xs = {L: summ[L]["product_messages"] / 1e6 for L in levels}
    # hồi quy tuyến tính thời gian ~ số message (theo bước) -> s / 1 triệu message, R²
    reg = []
    for step, g in df.groupby("step"):
        if len(g) >= 2:
            x, y = g["product_messages"] / 1e6, g["seconds"]
            b, a = np.polyfit(x, y, 1)
            r2 = 1 - ((y - (a + b * x)) ** 2).sum() / max(((y - y.mean()) ** 2).sum(), 1e-9)
            reg.append({"step": step, "s_per_1M_product_msgs": b, "intercept_s": a, "r2": r2})
    reg = pd.DataFrame(reg)
    df.to_csv(os.path.join(bench, "comparison", "summary.csv"), index=False)
    reg.to_csv(os.path.join(bench, "comparison", "regression.csv"), index=False)

    # 1) thời gian ~ số message, mỗi bước 1 đường (cùng thang giây)
    f, ax = fig(8.2, 4.6)
    top = df.groupby("step")["seconds"].max()
    for step in STEP_COLOR:
        g = df[df["step"] == step].sort_values("product_messages")
        if len(g):
            ax.plot(g["product_messages"] / 1e6, g["seconds"], marker="o", color=STEP_COLOR[step], label=STEP_VI[step])
            if top[step] >= 0.25 * top.max():      # chỉ ghi nhãn đường lớn; các đường sát đáy chồng nhau -> xem legend
                ax.text(g["product_messages"].iloc[-1] / 1e6, g["seconds"].iloc[-1], f"  {STEP_VI[step]}",
                        fontsize=8, color=INK, va="center")
    ax.set_xlabel("số message snapshot của mức (triệu)")
    ax.set_ylabel("giây")
    ax.set_title("Thời gian từng bước theo kích thước dữ liệu")
    ax.legend(loc="upper left", fontsize=8)
    ax.set_xlim(right=max(xs.values()) * 1.25)
    save(f, os.path.join(out, "cmp_seconds_vs_size.png"))

    # 2) throughput theo mức (small multiples: mỗi bước một panel vì thang khác nhau nhiều)
    steps = [s for s in STEP_COLOR if s in set(df["step"])]
    nc = 4
    nr = int(np.ceil(len(steps) / nc))
    f, axs = plt.subplots(nr, nc, figsize=(3.1 * nc, 2.6 * nr), squeeze=False)
    for ax, step in zip(axs.flat, steps):
        g = df[df["step"] == step].set_index("level").reindex(levels)
        ax.bar(range(len(levels)), g["rows_per_s"], color=STEP_COLOR[step], width=0.65)
        ax.set_xticks(range(len(levels)), levels, fontsize=8)
        ax.set_title(STEP_VI[step], fontsize=10)
        ax.yaxis.set_major_formatter(plt.FuncFormatter(count_fmt))
        ax.grid(axis="x", visible=False)
    for ax in list(axs.flat)[len(steps):]:
        ax.axis("off")
    f.suptitle("Throughput (dòng đầu vào / giây) theo mức", x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "cmp_throughput.png"))

    # 3) end-to-end xếp chồng: Kafka→raw (2 job) + bronze SQL + silver + gold + mart
    e2e = ["raw_product", "raw_review", "bronze_sql", "silver", "gold", "mart"]
    f, ax = fig(7.6, 4.2)
    bottom = np.zeros(len(levels))
    for step in e2e:
        v = df[df["step"] == step].set_index("level").reindex(levels)["seconds"].fillna(0).to_numpy() / 60
        ax.bar(range(len(levels)), v, bottom=bottom, color=STEP_COLOR[step], width=0.6, label=STEP_VI[step],
               edgecolor="white", linewidth=1)
        bottom += v
    for i, t in enumerate(bottom):
        ax.text(i, t, f"{vn(t, 1)} phút", ha="center", va="bottom", fontsize=9, color=INK)
    ax.set_xticks(range(len(levels)), levels)
    ax.set_ylabel("phút")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", fontsize=8)
    ax.set_title("End-to-end: Kafka → mart (bronze bằng SQL)")
    save(f, os.path.join(out, "cmp_end_to_end.png"))

    # 4) chồng đường lag sản phẩm của các mức (cùng thang)
    f, ax = fig(8, 4.2)
    for i, L in enumerate(levels):
        d = rd(os.path.join(bench, f"level_{L}", "metrics", "raw_product_batches.csv"))
        if d is None or not len(d):
            continue
        t0 = d["wall_ms"].iloc[0] - d["ms_triggerExecution"].iloc[0]
        lag0 = summ[L]["stages"].get("raw", {}).get("product", {}).get("lag_start") or summ[L]["product_messages"]
        ax.plot(np.r_[0, (d["wall_ms"] - t0) / 60000], np.r_[lag0, d["level_lag"]] / 1e6,
                color=SERIES[i], label=L)
    ax.set_xlabel("phút từ lúc job bắt đầu đọc")
    ax.set_ylabel("lag (triệu message)")
    ax.set_ylim(bottom=0)
    ax.legend(title="mức", loc="upper right")
    ax.set_title("Consumer lag Kafka → raw (sản phẩm), xả backlog ở từng mức")
    save(f, os.path.join(out, "cmp_lag.png"))

    # 5) p50 / p95 / p99 thời lượng batch theo mức
    f, axs = plt.subplots(1, 2, figsize=(10, 3.6), squeeze=False)
    for ax, k in zip(axs[0], ("product", "review")):
        for j, (q, c) in enumerate((("batch_ms_p50", SERIES[0]), ("batch_ms_p95", SERIES[1]), ("batch_ms_p99", SERIES[2]))):
            v = [(summ[L]["stages"].get("raw", {}).get(k, {}) or {}).get(q) for L in levels]
            ax.plot(levels, [np.nan if x is None else x / 1000 for x in v], marker="o", color=c, label=q[-3:])
        ax.set_title(f"Batch {KIND_VI[k]}")
        ax.set_ylabel("giây / batch")
        ax.set_ylim(bottom=0)
    axs[0][0].legend()
    f.suptitle("Processing latency micro-batch theo mức", x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "cmp_batch_latency.png"))

    # 6) RAM đỉnh + spill của ClickHouse theo stage SQL (2 panel: 2 đại lượng)
    f, axs = plt.subplots(1, 2, figsize=(10, 3.6), squeeze=False)
    for ax, key, lab in ((axs[0][0], "peak_mem_mb", "RAM đỉnh của truy vấn nặng nhất (MiB)"),
                         (axs[0][1], "spill_mb", "spill ra đĩa, tổng các file của stage (MiB)")):
        ax.yaxis.set_major_formatter(VN_FMT)
        for st, c in (("bronze_sql", SERIES[3]), ("silver", SERIES[4]), ("gold", SERIES[5]), ("mart", SERIES[6])):
            v = [summ[L]["stages"].get(st, {}).get(key) for L in levels]
            ax.plot(levels, [np.nan if x is None else x for x in v], marker="o", color=c, label=STEP_VI.get(st, st))
        ax.set_title(lab, fontsize=10)
        ax.set_ylim(bottom=0)
    axs[0][0].legend(fontsize=8)
    f.suptitle("Bộ nhớ và spill của ClickHouse theo mức", x=0.01, ha="left", fontweight="bold", color=INK)
    f.tight_layout()
    save(f, os.path.join(out, "cmp_memory_spill.png"))

    # 7) Spark vs SQL bronze theo mức
    f, ax = fig(7.2, 3.8)
    for step in ("bronze_spark", "bronze_sql"):
        g = df[df["step"] == step].set_index("level").reindex(levels)
        ax.plot(levels, g["seconds"], marker="o", color=STEP_COLOR[step], label=STEP_VI[step])
    ax.set_ylabel("giây (product + review)")
    ax.set_ylim(bottom=0)
    ax.legend()
    ax.set_title("raw → bronze: Spark vs SQL theo mức")
    save(f, os.path.join(out, "cmp_bronze_spark_sql.png"))

    # 8) dashboard p50 / p95 theo mức
    f, ax = fig(7.2, 3.6)
    for q, c in (("p50_s", SERIES[0]), ("p95_s", SERIES[1])):
        v = [summ[L]["stages"].get("serve", {}).get(q) for L in levels]
        ax.plot(levels, [np.nan if x is None else x * 1000 for x in v], marker="o", color=c, label=q[:3])
    ax.set_ylabel("ms / truy vấn")
    ax.set_ylim(bottom=0)
    ax.legend()
    ax.set_title("Latency truy vấn dashboard (mọi truy vấn gộp) theo mức")
    save(f, os.path.join(out, "cmp_serve_latency.png"))
    print(reg.to_string(index=False))
    print(sorted(os.listdir(out)))


# ---------------------------------------------------------------- lượt thử tối ưu o1 (scripts/32_run_opt.sh)
OPT_BASE = "#9a9a9a"          # mốc r1 / chạy lại r1: xám, lùi về sau ; biến thể tối ưu: màu slot cố định theo biến thể
OPT_COLOR = {"RA": SERIES[0], "RB": SERIES[1], "B12": SERIES[2]}
OPT_STEP_VI = {"raw": "Kafka→raw", "bronze": "raw→bronze Spark"}


def _opt_bars(ax, rows, colors, xmax):
    """Cột ngang: nhãn trục y = tên biến thể (nhãn trực tiếp), cuối cột = giây + tốc độ so với r1."""
    y = np.arange(len(rows))[::-1]
    ax.barh(y, [r["seconds"] for r in rows], 0.7, color=colors, edgecolor="white", linewidth=1.5)
    for yi, r in zip(y, rows):
        sp = f"  ×{vn(r['speedup'], 2)}" if r.get("speedup") and r["variant"] != "r1" else ""
        ax.text(r["seconds"] + xmax * 0.01, yi, f"{vn(r['seconds'])} s{sp}", va="center", fontsize=8.5, color=INK)
    ax.set_yticks(y, [f"{r['label']}\n{r['config']}" for r in rows], fontsize=8)
    ax.set_xlim(0, xmax * 1.28)
    ax.xaxis.set_major_formatter(VN_FMT)
    ax.set_xlabel("giây")
    ax.grid(axis="y", visible=False)


def opt_charts(bench, L):
    p = os.path.join(bench, f"level_{L}", "opt", "summary.json")
    if not os.path.exists(p):
        return
    rows = json.load(open(p, encoding="utf-8"))["rows"]
    out = os.path.join(bench, f"level_{L}", "charts")
    os.makedirs(out, exist_ok=True)

    def pick(layer, kind, vs):
        return [r for v in vs for r in rows if r["layer"] == layer and r["kind"] == kind and r["variant"] == v]

    # 1) r1 so với cấu hình tối ưu, theo loại dữ liệu (sản phẩm / review khác thang ~10× -> 2 panel)
    kinds = [k for k in ("product", "review") if pick("raw", k, ["RA", "RB"]) or pick("bronze", k, ["B12"])]
    if kinds:
        f, axs = plt.subplots(1, len(kinds), figsize=(6.4 * len(kinds), 4.4), squeeze=False)
        for ax, k in zip(axs[0], kinds):
            sel = [dict(r, label=f"{OPT_STEP_VI[r['layer']]} · {r['label']}")
                   for r in pick("raw", k, ["r1", "RA", "RB"]) + pick("bronze", k, ["r1", "B12"])]
            _opt_bars(ax, sel, [OPT_COLOR.get(r["variant"], OPT_BASE) for r in sel], max(r["seconds"] for r in sel))
            ax.set_title(KIND_VI[k].capitalize(), fontsize=10)
        f.suptitle(f"[{L}] Loader Spark: r1 so với cấu hình tối ưu (o1) · thời gian job (không tính khởi động spark-submit), ×N = nhanh hơn r1 N lần",
                   x=0.01, ha="left", fontweight="bold", color=INK)
        f.tight_layout()
        save(f, os.path.join(out, "opt_speedup.png"))
    # 2) tách tác động từng cách (chỉ mức có phần này: sản phẩm, R0..RB / B0..B12)
    raw_v = pick("raw", "product", ["r1", "R0", "R0b", "R3", "R4", "R5", "R5p", "RA", "RB"])
    br_v = pick("bronze", "product", ["r1", "B0", "B1", "B2", "B12"])
    if len(raw_v) > 3 or len(br_v) > 2:
        f, axs = plt.subplots(1, 2, figsize=(13, 5.0), gridspec_kw={"width_ratios": [1.15, 1]})
        for ax, sel, title in ((axs[0], raw_v, "Kafka → raw (sản phẩm)"),
                               (axs[1], br_v, "raw → bronze Spark (sản phẩm)")):
            if not sel:
                ax.set_visible(False)
                continue
            _opt_bars(ax, sel, [OPT_BASE if r["variant"] in ("r1", "R0", "R0b", "B0") else OPT_COLOR.get(r["variant"], SERIES[0])
                                for r in sel], max(r["seconds"] for r in sel))
            ax.set_title(title, fontsize=10)
        only_base = not [r for r in raw_v + br_v if r["variant"] in ("R3", "R4", "R5", "R5p", "B1", "B2")]
        f.suptitle(f"[{L}] " + ("Mốc cùng ngày: r1 chạy lại (R0) cạnh cấu hình tối ưu" if only_base else "Tách tác động từng cách")
                   + " · thời gian job, ×N so với r1 · xám = r1 và r1 chạy lại cùng ngày",
                   x=0.01, ha="left", fontweight="bold", color=INK)
        f.tight_layout()
        save(f, os.path.join(out, "opt_ablation.png"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--level")
    ap.add_argument("--compare", nargs="+")
    ap.add_argument("--opt", nargs="+", help="mức có level_<L>/opt/summary.json (lượt thử tối ưu o1)")
    ap.add_argument("--bench-dir", default=".")
    a = ap.parse_args()
    if a.level:
        level_charts(a.bench_dir, a.level)
    if a.compare:
        compare(a.bench_dir, a.compare)
    for L in a.opt or []:
        opt_charts(a.bench_dir, L)


if __name__ == "__main__":
    main()
