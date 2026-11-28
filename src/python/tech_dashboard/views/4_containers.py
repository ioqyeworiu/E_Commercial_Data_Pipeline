"""Trang container: tài nguyên từng container của pipeline so với giới hạn trong docker-compose.yml."""
import pandas as pd
import streamlit as st

from core import charts as C
from core import components as UI
from core import data_source as ds
from core import thresholds as TH


def render(now: int, range_key: str) -> None:
    hist = ds.container_history(range_key, now)
    cur = ds.recent_containers(now, seconds=0)
    status = ds.container_status(now)
    period = ds.RANGES[range_key].label

    row = st.columns(4)
    running = int((status["status"] == "running").sum())
    UI.kpi(row[0], "run", "Container đang chạy", f"{running} / {len(status)}",
           accent=None if running == len(status) else "critical")
    UI.kpi(row[1], "restart", "Tổng số lần khởi động lại", str(int(status["restarts"].sum())))
    top_cpu = cur.loc[cur["cpu_pct"].idxmax()]
    UI.kpi(row[2], "topcpu", f"CPU căng nhất: {top_cpu['container']}", UI.fmt_pct(top_cpu["cpu_pct"]),
           current=top_cpu["cpu_pct"], th=TH.CONTAINER_CPU)
    top_mem = cur.loc[cur["mem_pct"].idxmax()]
    UI.kpi(row[3], "topmem", f"RAM căng nhất: {top_mem['container']}", UI.fmt_pct(top_mem["mem_pct"]),
           current=top_mem["mem_pct"], th=TH.CONTAINER_MEM)

    left, right = st.columns(2)
    with left, UI.card("ct-cpu", "CPU so với giới hạn", "Tại thời điểm hiện tại."):
        text = [f"{UI.fmt_pct(v, 0)} của {n} CPU" for v, n in zip(cur["cpu_pct"], cur["cpu_limit"])]
        C.show(C.usage_bars(cur["container"], cur["cpu_pct"], TH.CONTAINER_CPU, text=text), "ct_cpu")
    with right, UI.card("ct-mem", "RAM so với giới hạn", "Tại thời điểm hiện tại."):
        text = [f"{UI.fmt_num(u)} / {UI.fmt_num(m)} MB" for u, m in zip(cur["mem_mb"], cur["mem_limit_mb"])]
        C.show(C.usage_bars(cur["container"], cur["mem_pct"], TH.CONTAINER_MEM, text=text), "ct_mem")

    with UI.card("ct-hist", "Diễn biến theo từng container",
                 f"{period} · % so với giới hạn · đường vàng là ngưỡng cần lưu ý"):
        metric = st.segmented_control("Chỉ số", ["RAM", "CPU"], default="RAM", key="ct_metric") or "RAM"
        col, th = ("mem_pct", TH.CONTAINER_MEM) if metric == "RAM" else ("cpu_pct", TH.CONTAINER_CPU)
        C.show(C.small_multiples(hist, "container", col, th), "ct_hist")

    with UI.card("ct-status", "Trạng thái"):
        view = pd.DataFrame({
            "Container": status["container"],
            "Trạng thái": ["🟢 running" if s == "running" else f"🔴 {s}" for s in status["status"]],
            "Health check": status["health"],
            "Số lần restart": status["restarts"],
            "Chạy được": [UI.fmt_duration(s) for s in status["uptime_s"]],
        })
        st.dataframe(view, hide_index=True, width="stretch")

    UI.data_expander(hist, "containers")


UI.page_header("Container", "Container nào sắp chạm giới hạn CPU hoặc RAM?")
UI.live(render)
