"""Trang ổ cứng: dung lượng, tốc độ, độ trễ, docker_data.vhdx và dự báo đầy đĩa."""
import streamlit as st

from core import charts as C
from core import components as UI
from core import data_source as ds
from core import thresholds as TH


def _days(x: float | None) -> str:
    if x is None:
        return "không tăng"
    if x == 0:
        return "đã vượt"
    if x > 365:
        return "hơn 1 năm"
    return f"{UI.fmt_num(x)} ngày"


def render(now: int, range_key: str) -> None:
    cur = ds.latest(now)
    df = ds.history(range_key, now)
    period = ds.RANGES[range_key].label

    names, values, text = [], [], []
    for k, d in ds.DISKS.items():
        names.append(d["label"])
        values.append(cur[f"disk_{k}_pct"])
        text.append(f"{UI.fmt_num(cur[f'disk_{k}_used_gb'], 1)} / {d['total_gb']:g} GB "
                    f"({UI.fmt_pct(cur[f'disk_{k}_pct'])})")
    with UI.card("disk-cap", "Dung lượng từng ổ", "So với sức chứa của ổ, tại thời điểm hiện tại."):
        C.show(C.usage_bars(names, values, TH.DISK, text=text), "disk_cap")

    st.markdown("##### Dự báo đầy đĩa")
    row = st.columns(len(ds.DISKS) + 1)
    for col, (k, d) in zip(row, ds.DISKS.items()):
        fc = TH.disk_forecast(now, k)
        UI.kpi(col, f"fc-{k}", f"Ổ {d['label']} chạm {TH.DISK.critical:g}% sau", _days(fc["days_to_critical"]),
               current=cur[f"disk_{k}_pct"], th=TH.DISK,
               note=f"+{UI.fmt_num(fc['per_day_gb'], 2)} GB/ngày",
               help=f"Ngoại suy tuyến tính từ tốc độ tăng trung vị trong 7 ngày gần nhất. "
                    f"Đầy 100% sau: {_days(fc['days_to_full'])}.")
    UI.kpi(row[-1], "vhdx", "docker_data.vhdx (trên E:)", f"{UI.fmt_num(cur['vhdx_gb'], 1)} GB",
           note="không tự co lại",
           help="File đĩa ảo của Docker Desktop chỉ phình ra. Muốn thu nhỏ phải nén thủ công.")

    tabs = st.tabs([f"Ổ {d['label']}" for d in ds.DISKS.values()])
    for tab, (k, d) in zip(tabs, ds.DISKS.items()):
        with tab:
            with UI.card(f"disk-rw-{k}", f"Tốc độ đọc / ghi ổ {d['label']}", period):
                C.show(C.lines(df, [(f"disk_{k}_read_mbs", "Đọc"), (f"disk_{k}_write_mbs", "Ghi")],
                               unit="MB/s"), f"rw_{k}")
            left, right = st.columns(2)
            with left, UI.card(f"disk-iops-{k}", "IOPS (số lượt đọc ghi mỗi giây)", period):
                C.show(C.area(df, f"disk_{k}_iops", "IOPS", unit=" IOPS"), f"iops_{k}")
            with right, UI.card(f"disk-lat-{k}", "Độ trễ (ms)", period):
                C.show(C.area(df, f"disk_{k}_latency_ms", "Độ trễ", unit=" ms", th=TH.DISK_LATENCY),
                       f"lat_{k}")
            with UI.card(f"disk-used-{k}", f"Dung lượng đã dùng của ổ {d['label']} (GB)",
                         f"{period} · đường đỏ là mức {TH.DISK.critical:g}% sức chứa"):
                f = C.area(df, f"disk_{k}_used_gb", "Đã dùng", unit=" GB", y_max=d["total_gb"], height=240)
                f.add_hline(y=d["total_gb"] * TH.DISK.critical / 100,
                            line=dict(color="#d03b3b", width=1, dash="dash"),
                            annotation_text=f"Nghiêm trọng {TH.DISK.critical:g}%", annotation_position="top left")
                C.show(f, f"used_{k}")

    UI.data_expander(df[["time", "vhdx_gb"] + [c for c in df.columns if c.startswith("disk_")]], "disk")


UI.page_header("Ổ cứng", "Ổ nào sắp đầy, và đĩa có đang là nút thắt khi chạy batch không?")
UI.live(render)
