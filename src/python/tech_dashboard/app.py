"""Dashboard kỹ thuật: CPU, RAM, ổ cứng, container của máy chạy pipeline.

Chạy:  streamlit run app.py   (trong container: cổng 8502, xem README.md)
"""
from __future__ import annotations

import streamlit as st

st.set_page_config(page_title="Dashboard kỹ thuật", page_icon=":material/monitor_heart:",
                   layout="wide", initial_sidebar_state="expanded")

from core import components as UI  # noqa: E402  (sau set_page_config)
from core import data_source as ds  # noqa: E402

UI.inject_css()

pg = st.navigation([
    st.Page("views/1_overview.py", title="Tổng quan", icon=":material/monitor_heart:", default=True),
    st.Page("views/2_cpu_ram.py", title="CPU & RAM", icon=":material/memory:"),
    st.Page("views/3_disk.py", title="Ổ cứng", icon=":material/hard_drive:"),
    st.Page("views/4_containers.py", title="Container", icon=":material/deployed_code:"),
])

with st.sidebar:
    st.segmented_control("Khoảng thời gian", list(ds.RANGES), default=ds.DEFAULT_RANGE, key="range_key")
    st.toggle("Tự làm mới", value=True, key="auto_refresh")
    st.select_slider("Chu kỳ làm mới (giây)", options=[5, 10, 30, 60], value=10, key="refresh_s",
                     disabled=not st.session_state.get("auto_refresh", True))
    st.markdown(
        "<div class='side-card'>"
        f"<b>Cấu hình máy</b><br>{ds.N_CORES} luồng CPU · {ds.RAM_TOTAL_GB:g} GB RAM<br>"
        + " · ".join(f"{d['label']} {d['total_gb']:g} GB" for d in ds.DISKS.values())
        + "</div>",
        unsafe_allow_html=True,
    )
    UI.default_light_theme()

pg.run()
