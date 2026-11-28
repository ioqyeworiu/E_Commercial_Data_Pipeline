"""Ngưỡng cảnh báo, danh sách cảnh báo đang mở và dự báo đầy đĩa."""
from __future__ import annotations

from dataclasses import dataclass

import pandas as pd

from core import data_source as ds


@dataclass(frozen=True)
class Threshold:
    warning: float
    critical: float
    unit: str = "%"


CPU = Threshold(75, 90)
CPU_TEMP = Threshold(75, 85, "°C")
RAM = Threshold(80, 90)
SWAP = Threshold(25, 50)
DISK = Threshold(80, 90)
DISK_LATENCY = Threshold(20, 50, "ms")
CONTAINER_CPU = Threshold(80, 95)
CONTAINER_MEM = Threshold(85, 95)

LEVEL_LABEL = {None: "Bình thường", "warning": "Cần lưu ý", "critical": "Nghiêm trọng"}
LEVEL_ICON = {None: "🟢", "warning": "🟡", "critical": "🔴"}


def level(value: float, th: Threshold) -> str | None:
    if value >= th.critical:
        return "critical"
    if value >= th.warning:
        return "warning"
    return None


def _since(times: pd.Series, values: pd.Series, th: Threshold) -> tuple[pd.Timestamp, bool]:
    """Thời điểm bắt đầu chuỗi vượt ngưỡng liên tục tính đến hiện tại.
    Trả (mốc, True nếu đã vượt ngay từ đầu cửa sổ quan sát)."""
    below = (values < th.warning).to_numpy().nonzero()[0]
    if len(below) == 0:
        return times.iloc[0], True
    return times.iloc[min(below[-1] + 1, len(times) - 1)], False


def open_alerts(now: int) -> pd.DataFrame:
    """Chỉ số đang vượt ngưỡng tại thời điểm hiện tại. Nghiêm trọng đứng trước."""
    host = ds.recent(now)
    checks = [("CPU toàn máy", "cpu_pct", CPU), ("Nhiệt độ CPU", "cpu_temp_c", CPU_TEMP),
              ("RAM", "ram_pct", RAM), ("Swap", "swap_pct", SWAP)]
    for key, d in ds.DISKS.items():
        checks.append((f"Dung lượng ổ {d['label']}", f"disk_{key}_pct", DISK))
        checks.append((f"Độ trễ ổ {d['label']}", f"disk_{key}_latency_ms", DISK_LATENCY))

    series = [(name, host["time"], host[col], th) for name, col, th in checks]
    for name, g in ds.recent_containers(now).groupby("container", sort=False):
        series.append((f"CPU container {name}", g["time"], g["cpu_pct"], CONTAINER_CPU))
        series.append((f"RAM container {name}", g["time"], g["mem_pct"], CONTAINER_MEM))

    rows = []
    for name, times, values, th in series:
        value = float(values.iloc[-1])
        lv = level(value, th)
        if lv is None:
            continue
        since, whole_window = _since(times, values, th)
        rows.append({
            "level": lv, "metric": name, "value": value, "unit": th.unit,
            "threshold": th.critical if lv == "critical" else th.warning,
            "since": since, "whole_window": whole_window,
        })
    out = pd.DataFrame(rows, columns=["level", "metric", "value", "unit", "threshold", "since", "whole_window"])
    return out.sort_values("level", kind="stable").reset_index(drop=True)   # "critical" < "warning"


def disk_forecast(now: int, key: str) -> dict:
    """Tốc độ tăng = trung vị chênh lệch giữa các mẫu cách nhau 1 giờ, quy ra GB/ngày.
    Dùng trung vị để đợt file tạm hay lần dọn đĩa không làm lệch kết quả."""
    trend = ds.disk_trend(now)
    per_day = float(trend[f"disk_{key}_used_gb"].diff().median() * 24)
    total = ds.DISKS[key]["total_gb"]
    used = float(ds.latest(now)[f"disk_{key}_used_gb"])

    def days_to(pct: float) -> float | None:
        room = total * pct / 100 - used
        if room <= 0:
            return 0.0
        return room / per_day if per_day > 0.01 else None

    return {"per_day_gb": per_day, "used_gb": used, "total_gb": total,
            "days_to_critical": days_to(DISK.critical), "days_to_full": days_to(100)}
