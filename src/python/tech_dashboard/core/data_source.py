"""Lớp đọc số liệu. Các trang CHỈ gọi qua file này.

Muốn nối số đo thật: viết lại thân các hàm dưới đây, giữ nguyên tên hàm, tên cột và đơn vị
(mô tả trong README.md, mục "Nối số liệu thật").
"""
from __future__ import annotations

import time
from dataclasses import dataclass

import numpy as np
import pandas as pd

from core import mock_data as mock

N_CORES = mock.N_CORES
RAM_TOTAL_GB = mock.RAM_TOTAL_GB
SWAP_TOTAL_GB = mock.SWAP_TOTAL_GB
DISKS = mock.DISKS

SAMPLE_S = 10   # chu kỳ lấy mẫu gốc


@dataclass(frozen=True)
class Range:
    seconds: int
    bucket_s: int    # độ rộng một điểm trên biểu đồ
    sample_s: int    # lấy mẫu bên trong bucket rồi lấy trung bình
    label: str


RANGES = {
    "1 giờ": Range(3600, 10, 10, "1 giờ qua"),
    "6 giờ": Range(6 * 3600, 60, 10, "6 giờ qua"),
    "24 giờ": Range(24 * 3600, 300, 60, "24 giờ qua"),
    "7 ngày": Range(7 * 86400, 1800, 300, "7 ngày qua"),
}
DEFAULT_RANGE = "6 giờ"


def now_ts() -> int:
    return int(time.time()) // SAMPLE_S * SAMPLE_S


def _grid(rng: Range, now: int) -> np.ndarray:
    start = (now - rng.seconds) // rng.bucket_s * rng.bucket_s + rng.bucket_s
    return np.arange(start, now + 1, rng.sample_s, dtype=np.int64)


def history(range_key: str, now: int) -> pd.DataFrame:
    rng = RANGES[range_key]
    df = mock.host_metrics(_grid(rng, now))
    return df.groupby(df["time"].dt.floor(f"{rng.bucket_s}s")).mean(numeric_only=True).reset_index()


def container_history(range_key: str, now: int) -> pd.DataFrame:
    rng = RANGES[range_key]
    df = mock.container_metrics(_grid(rng, now))
    bucket = df["time"].dt.floor(f"{rng.bucket_s}s")
    return df.groupby(["container", bucket], sort=False).mean(numeric_only=True).reset_index()


def latest(now: int) -> pd.Series:
    """Giá trị tức thời của máy."""
    return mock.host_metrics(np.array([now])).iloc[0]


def recent(now: int, seconds: int = 3600) -> pd.DataFrame:
    """Chuỗi mẫu gốc gần đây (dùng cho cảnh báo: đã vượt ngưỡng từ lúc nào)."""
    return mock.host_metrics(np.arange(now - seconds, now + 1, SAMPLE_S))


def recent_containers(now: int, seconds: int = 3600) -> pd.DataFrame:
    return mock.container_metrics(np.arange(now - seconds, now + 1, SAMPLE_S))


def disk_trend(now: int, days: int = 7) -> pd.DataFrame:
    """Mẫu theo giờ để ước lượng tốc độ đầy đĩa (không phụ thuộc khoảng thời gian đang xem)."""
    end = now // 3600 * 3600
    return mock.host_metrics(np.arange(end - days * 86400, end + 1, 3600))


def uptime_seconds(now: int) -> int:
    return mock.uptime_seconds(now)


def container_status(now: int) -> pd.DataFrame:
    return mock.container_status(now)


def top_processes(now: int) -> pd.DataFrame:
    return mock.top_processes(now)
