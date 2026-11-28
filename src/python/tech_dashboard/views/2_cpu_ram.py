"""Trang CPU & RAM."""
import streamlit as st

from core import charts as C
from core import components as UI
from core import data_source as ds
from core import thresholds as TH


def render(now: int, range_key: str) -> None:
    cur = ds.latest(now)
    df = ds.history(range_key, now)
    period = ds.RANGES[range_key].label

    row = st.columns(4)
    UI.kpi(row[0], "cpu", "CPU hiện tại", UI.fmt_pct(cur["cpu_pct"]), current=cur["cpu_pct"], th=TH.CPU)
    UI.kpi(row[1], "temp", "Nhiệt độ CPU", f"{UI.fmt_num(cur['cpu_temp_c'], 1)} °C",
           current=cur["cpu_temp_c"], th=TH.CPU_TEMP)
    UI.kpi(row[2], "ram", "RAM hiện tại", UI.fmt_pct(cur["ram_pct"]), current=cur["ram_pct"], th=TH.RAM)
    UI.kpi(row[3], "swap", "Swap", f"{UI.fmt_num(cur['swap_used_gb'], 2)} GB",
           current=cur["swap_pct"], th=TH.SWAP, help=f"Tổng swap {ds.SWAP_TOTAL_GB:g} GB.")

    with UI.card("cpu-total", "CPU toàn máy", f"{period} · trung bình {UI.fmt_pct(df['cpu_pct'].mean())}, "
                                              f"điểm cao nhất {UI.fmt_pct(df['cpu_pct'].max())}"):
        C.show(C.area(df, "cpu_pct", "CPU", th=TH.CPU, y_max=100, height=290), "cpu_total")

    with UI.card("cpu-cores", "Tải theo từng core", "Ô càng đậm (giao diện tối: càng sáng) thì core càng bận."):
        C.show(C.core_heatmap(df, ds.N_CORES), "cpu_cores")

    with UI.card("cpu-temp", "Nhiệt độ CPU", period):
        C.show(C.area(df, "cpu_temp_c", "Nhiệt độ", unit=" °C", th=TH.CPU_TEMP, height=240), "cpu_temp")

    left, right = st.columns([3, 2])
    with left, UI.card("ram-split", "RAM được chia thế nào", "Cache có thể được giải phóng khi chương trình cần."):
        C.show(C.ram_stack(df, ds.RAM_TOTAL_GB), "ram_split")
    with right, UI.card("swap", "Swap đang dùng", "Swap tăng cao nghĩa là máy đang thiếu RAM."):
        C.show(C.area(df, "swap_pct", "Swap", th=TH.SWAP, height=300), "swap_hist")

    procs = ds.top_processes(now)
    left, right = st.columns(2)
    with left, UI.card("proc-cpu", "Tiến trình dùng CPU nhiều nhất", "Tại thời điểm hiện tại."):
        st.dataframe(
            procs.nlargest(6, "cpu_pct")[["process", "cpu_pct"]], hide_index=True, width="stretch",
            column_config={"process": "Tiến trình",
                           "cpu_pct": st.column_config.ProgressColumn("CPU", min_value=0, max_value=100,
                                                                      format="%.1f%%")})
    with right, UI.card("proc-ram", "Tiến trình dùng RAM nhiều nhất", "Tại thời điểm hiện tại."):
        st.dataframe(
            procs.nlargest(6, "mem_mb")[["process", "mem_mb"]], hide_index=True, width="stretch",
            column_config={"process": "Tiến trình",
                           "mem_mb": st.column_config.ProgressColumn(
                               "RAM", min_value=0, max_value=int(ds.RAM_TOTAL_GB * 1024), format="%.0f MB")})

    cols = ["time", "cpu_pct", "cpu_temp_c", "ram_pct", "ram_used_gb", "ram_cache_gb", "ram_free_gb",
            "swap_used_gb"] + [f"core_{c}" for c in range(ds.N_CORES)]
    UI.data_expander(df[cols], "cpu_ram")


UI.page_header("CPU & RAM", "Bộ xử lý và bộ nhớ đang được dùng ra sao, core hay tiến trình nào đang nặng?")
UI.live(render)
