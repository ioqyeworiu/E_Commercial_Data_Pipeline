"""Trang tổng quan: tình trạng hiện tại, xu hướng, cảnh báo đang mở."""
import streamlit as st

from core import charts as C
from core import components as UI
from core import data_source as ds
from core import thresholds as TH


def render(now: int, range_key: str) -> None:
    cur = ds.latest(now)
    df = ds.history(range_key, now)
    alerts = TH.open_alerts(now)
    period = ds.RANGES[range_key].label

    total_disk = sum(d["total_gb"] for d in ds.DISKS.values())
    used_disk = sum(cur[f"disk_{k}_used_gb"] for k in ds.DISKS)
    worst_disk = max(cur[f"disk_{k}_pct"] for k in ds.DISKS)

    row = st.columns(3)
    UI.kpi(row[0], "cpu", "CPU", UI.fmt_pct(cur["cpu_pct"]), current=cur["cpu_pct"], th=TH.CPU,
           note=f"{UI.fmt_num(cur['cpu_temp_c'])} °C", spark=df["cpu_pct"])
    UI.kpi(row[1], "ram", "RAM", UI.fmt_pct(cur["ram_pct"]), current=cur["ram_pct"], th=TH.RAM,
           note=f"{UI.fmt_num(cur['ram_used_gb'], 1)} / {ds.RAM_TOTAL_GB:g} GB", spark=df["ram_pct"])
    UI.kpi(row[2], "disk", "Ổ cứng (tất cả ổ)", UI.fmt_pct(used_disk / total_disk * 100), current=worst_disk,
           th=TH.DISK, note=f"{UI.fmt_num(used_disk)} / {UI.fmt_num(total_disk)} GB",
           spark=sum(df[f"disk_{k}_used_gb"] for k in ds.DISKS),
           help="Phần trăm là tổng của mọi ổ. Mức cảnh báo lấy theo ổ đầy nhất.")

    row = st.columns(3)
    UI.kpi(row[0], "net", "Mạng (nhận)", f"{UI.fmt_num(cur['net_rx_mbs'], 1)} MB/s",
           note=f"gửi {UI.fmt_num(cur['net_tx_mbs'], 1)} MB/s", spark=df["net_rx_mbs"])
    UI.kpi(row[1], "uptime", "Thời gian chạy liên tục", UI.fmt_duration(ds.uptime_seconds(now)),
           note="từ lần khởi động gần nhất")
    n_crit = int((alerts["level"] == "critical").sum())
    UI.kpi(row[2], "alerts", "Cảnh báo đang mở", str(len(alerts)),
           accent="critical" if n_crit else ("warning" if len(alerts) else None),
           note=f"{n_crit} nghiêm trọng · {len(alerts) - n_crit} cần lưu ý")

    with UI.card("alerts", "Cảnh báo đang mở", "Chỉ số đang vượt ngưỡng ngay lúc này."):
        UI.alert_table(alerts)

    left, right = st.columns(2)
    with left, UI.card("ov-cpu", "CPU theo thời gian", period):
        C.show(C.area(df, "cpu_pct", "CPU", th=TH.CPU, y_max=100), "ov_cpu")
    with right, UI.card("ov-ram", "RAM theo thời gian", period):
        C.show(C.area(df, "ram_pct", "RAM", th=TH.RAM, y_max=100), "ov_ram")

    left, right = st.columns(2)
    with left, UI.card("ov-disk", "Mức đầy của từng ổ", "So với sức chứa của ổ, tại thời điểm hiện tại."):
        names = [d["label"] for d in ds.DISKS.values()]
        values = [cur[f"disk_{k}_pct"] for k in ds.DISKS]
        text = [f"{UI.fmt_pct(cur[f'disk_{k}_pct'])} · còn {UI.fmt_num(d['total_gb'] - cur[f'disk_{k}_used_gb'])} GB"
                for k, d in ds.DISKS.items()]
        C.show(C.usage_bars(names, values, TH.DISK, text=text, height=260), "ov_disk")
    with right, UI.card("ov-net", "Lưu lượng mạng", period):
        C.show(C.lines(df, [("net_rx_mbs", "Nhận"), ("net_tx_mbs", "Gửi")], unit="MB/s"), "ov_net")


UI.page_header("Tổng quan hệ thống", "Máy có đang quá tải hay sắp hết tài nguyên không?")
UI.live(render)
