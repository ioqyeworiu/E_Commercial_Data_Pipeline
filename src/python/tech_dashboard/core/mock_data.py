"""Sinh số liệu kỹ thuật GIẢ LẬP cho bản demo.

Mọi giá trị là hàm tất định của (SEED, kênh, mốc thời gian): gọi lại ở thời điểm sau thì phần lịch sử
giữ nguyên, chỉ có thêm điểm mới. Thời gian vào là epoch giây (UTC).

Cấu hình máy và giới hạn container dưới đây là giả định để demo (giới hạn lấy theo docker-compose.yml).
"""
from __future__ import annotations

import zlib

import numpy as np
import pandas as pd

SEED = 20261128
HOUR = 3600
DAY = 24 * HOUR
TZ_OFFSET = 7 * HOUR   # Việt Nam UTC+7, không có giờ mùa hè

N_CORES = 12
RAM_TOTAL_GB = 16.0
SWAP_TOTAL_GB = 4.0

# base_gb + growth_gb_day * (số ngày kể từ lần dọn gần nhất). Mỗi CLEANUP_DAYS ngày "dọn đĩa" một lần
# để số liệu không tăng vô hạn.
DISKS = {
    "C": {"label": "C:", "total_gb": 164.0, "base_gb": 133.0, "growth_gb_day": 0.35},
    "E": {"label": "E:", "total_gb": 157.0, "base_gb": 76.0, "growth_gb_day": 0.90},
}
CLEANUP_DAYS = 21
VHDX_BASE_GB = 38.0          # docker_data.vhdx nằm trên E:
VHDX_GROWTH_GB_DAY = 0.55

# tên: (giới hạn CPU, giới hạn RAM MB, CPU nền %, tăng khi có batch %, RAM nền %, RAM tăng khi có batch %)
CONTAINERS = {
    "clickhouse_server": (2, 3072, 14, 55, 52, 28),
    "kafka_1":           (1, 1024, 11, 25, 88, 4),
    "spark_master":      (1, 1024, 5, 62, 38, 42),
    "spark_worker_1":    (1, 1024, 2, 88, 27, 55),
    "spark_worker_2":    (1, 1024, 2, 84, 27, 52),
    "pg_crawler_db":     (1, 1024, 4, 5, 21, 3),
    "streamlit_dashboard": (1, 1024, 2, 1, 24, 1),
}

BURST_SLOT = 2 * HOUR   # mỗi khung 2 giờ có một đợt "Spark batch"


# ---------------------------------------------------------------------------------------------------
# Nhiễu tất định
# ---------------------------------------------------------------------------------------------------
def _hash(channel: str, idx: np.ndarray) -> np.ndarray:
    """splitmix64: (kênh, chỉ số nguyên) -> số thực đều trong [0, 1)."""
    key = np.uint64((SEED << 32) ^ zlib.crc32(channel.encode()))
    x = np.asarray(idx, dtype=np.int64).astype(np.uint64) + key
    with np.errstate(over="ignore"):
        x = x + np.uint64(0x9E3779B97F4A7C15)
        x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        x = x ^ (x >> np.uint64(31))
    return (x >> np.uint64(11)).astype(np.float64) / float(1 << 53)


def _noise(channel: str, t: np.ndarray, period: int) -> np.ndarray:
    """Nhiễu trơn trong [-1, 1]: nội suy giữa các nút cách nhau `period` giây."""
    i = t // period
    frac = (t % period) / period
    w = frac * frac * (3 - 2 * frac)
    return (_hash(channel, i) * (1 - w) + _hash(channel, i + 1) * w) * 2 - 1


def burst(t: np.ndarray) -> np.ndarray:
    """Cường độ đợt batch tại mỗi thời điểm, 0..1."""
    slot = t // BURST_SLOT
    dur = (12 + 28 * _hash("burst_dur", slot)) * 60
    start = _hash("burst_start", slot) * (BURST_SLOT - dur)
    power = 0.55 + 0.45 * _hash("burst_power", slot)
    pos = t - slot * BURST_SLOT - start
    ramp = 150.0   # giây tăng / giảm tải
    shape = np.clip(np.minimum(pos / ramp, (dur - pos) / ramp), 0, 1)
    return shape * power


def _daily(t: np.ndarray) -> np.ndarray:
    """Chu kỳ ngày: thấp lúc 3h sáng, cao lúc 15h (giờ Việt Nam)."""
    hour = ((t + TZ_OFFSET) % DAY) / HOUR
    return 0.5 - 0.5 * np.cos((hour - 3) / 24 * 2 * np.pi)


def _days_since_cleanup(t: np.ndarray) -> np.ndarray:
    return (t % (CLEANUP_DAYS * DAY)) / DAY


# ---------------------------------------------------------------------------------------------------
# Số liệu máy
# ---------------------------------------------------------------------------------------------------
def host_metrics(t: np.ndarray) -> pd.DataFrame:
    """Một dòng cho mỗi mốc thời gian trong `t` (epoch giây, số nguyên)."""
    t = np.asarray(t, dtype=np.int64)
    b = burst(t)
    day = _daily(t)
    out: dict[str, np.ndarray] = {}

    cores = []
    for c in range(N_CORES):
        weight = 0.75 + 0.5 * _hash("core_weight", np.array([c]))[0]
        v = (7 + 20 * day + 62 * b) * weight + 9 * _noise(f"core{c}", t, 90) + 6 * _noise(f"core{c}f", t, 10)
        v = np.clip(v, 0.5, 100)
        out[f"core_{c}"] = v
        cores.append(v)
    cpu = np.mean(cores, axis=0)
    out["cpu_pct"] = cpu
    out["cpu_temp_c"] = 43 + 0.43 * cpu + 2.0 * _noise("temp", t, 300)

    used = np.clip(8.1 + 1.5 * day + 4.9 * b + 0.45 * _noise("ram", t, 600) + 0.15 * _noise("ramf", t, 30), 4, 15.4)
    free_room = RAM_TOTAL_GB - used
    cache = free_room * np.clip(0.62 + 0.12 * _noise("cache", t, 1800), 0.2, 0.85)
    out["ram_used_gb"] = used
    out["ram_cache_gb"] = cache
    out["ram_free_gb"] = RAM_TOTAL_GB - used - cache
    out["ram_pct"] = used / RAM_TOTAL_GB * 100
    out["swap_used_gb"] = np.clip(0.35 + 1.1 * b + 0.1 * _noise("swap", t, 900), 0, SWAP_TOTAL_GB)
    out["swap_pct"] = out["swap_used_gb"] / SWAP_TOTAL_GB * 100

    since = _days_since_cleanup(t)
    for key, d in DISKS.items():
        spill = (2.4 if key == "E" else 0.5) * b   # file tạm khi chạy batch, xoá sau đó
        used_gb = d["base_gb"] + d["growth_gb_day"] * since + spill + 0.05 * _noise(f"du{key}", t, 1200)
        used_gb = np.clip(used_gb, 0, d["total_gb"])
        out[f"disk_{key}_used_gb"] = used_gb
        out[f"disk_{key}_pct"] = used_gb / d["total_gb"] * 100
        heavy = 1.0 if key == "E" else 0.18
        read = np.clip(3 + 150 * b * heavy + 5 * _noise(f"rd{key}", t, 60), 0.1, None)
        write = np.clip(2 + 115 * b * heavy + 4 * _noise(f"wr{key}", t, 45), 0.1, None)
        out[f"disk_{key}_read_mbs"] = read
        out[f"disk_{key}_write_mbs"] = write
        out[f"disk_{key}_iops"] = np.clip(40 + (read + write) * 9 + 25 * _noise(f"io{key}", t, 40), 5, None)
        out[f"disk_{key}_latency_ms"] = np.clip(
            2.2 + 24 * (b * heavy) ** 2 + 1.1 * _noise(f"lat{key}", t, 50), 0.4, None)

    # vhdx chỉ phình ra, không tự co lại (chỉ nhỏ đi khi nén thủ công, tức lúc "dọn đĩa")
    out["vhdx_gb"] = VHDX_BASE_GB + VHDX_GROWTH_GB_DAY * since

    out["net_rx_mbs"] = np.clip(0.8 + 2.4 * day + 6 * b + 0.8 * _noise("rx", t, 40), 0.02, None)
    out["net_tx_mbs"] = np.clip(0.3 + 0.8 * day + 3 * b + 0.3 * _noise("tx", t, 40), 0.02, None)

    df = pd.DataFrame(out)
    df.insert(0, "time", local_time(t))
    return df


def local_time(t: np.ndarray) -> pd.DatetimeIndex:
    return pd.to_datetime(np.asarray(t, dtype=np.int64) + TZ_OFFSET, unit="s")


def uptime_seconds(now: int) -> int:
    """Máy "khởi động lại" mỗi 5 ngày."""
    return int(now % (5 * DAY))


# ---------------------------------------------------------------------------------------------------
# Container và tiến trình
# ---------------------------------------------------------------------------------------------------
def container_metrics(t: np.ndarray) -> pd.DataFrame:
    """Dạng dài: time, container, cpu_pct (so với giới hạn), mem_mb, mem_limit_mb, mem_pct, cpu_limit."""
    t = np.asarray(t, dtype=np.int64)
    b = burst(t)
    frames = []
    for name, (cpus, mem_limit, cpu_base, cpu_burst, mem_base, mem_burst) in CONTAINERS.items():
        cpu = np.clip(cpu_base + cpu_burst * b + 3.5 * _noise(f"c_{name}", t, 60), 0.2, 100)
        mem_pct = np.clip(mem_base + mem_burst * b + 2.2 * _noise(f"m_{name}", t, 700), 3, 99.5)
        frames.append(pd.DataFrame({
            "time": local_time(t), "container": name, "cpu_pct": cpu, "mem_pct": mem_pct,
            "mem_mb": mem_pct / 100 * mem_limit, "mem_limit_mb": mem_limit, "cpu_limit": cpus,
        }))
    return pd.concat(frames, ignore_index=True)


def container_status(now: int) -> pd.DataFrame:
    restarts = {"spark_worker_1": 1, "spark_worker_2": 2, "kafka_1": 1}
    up = uptime_seconds(now)
    rows = []
    for i, name in enumerate(CONTAINERS):
        rows.append({
            "container": name,
            "status": "running",
            "health": "—" if name.startswith("spark_worker") else "healthy",
            "restarts": restarts.get(name, 0),
            "uptime_s": max(up - 90 * i - 3000 * restarts.get(name, 0), 60),
        })
    return pd.DataFrame(rows)


def top_processes(now: int) -> pd.DataFrame:
    t = np.array([now], dtype=np.int64)
    b = float(burst(t)[0])
    # tên: (CPU nền %, CPU tăng khi batch %, RAM nền MB, RAM tăng khi batch MB)
    procs = {
        "vmmemWSL (Docker)": (9, 55, 5200, 3900),
        "msedge.exe (crawler)": (6.5, 2, 1450, 80),
        "Code.exe": (2.4, 0.5, 1180, 40),
        "chrome.exe": (2.0, 0.3, 980, 30),
        "MsMpEng.exe (Defender)": (1.4, 4.5, 330, 120),
        "dwm.exe": (1.1, 0.2, 210, 10),
        "explorer.exe": (0.6, 0.1, 240, 10),
        "python.exe": (0.9, 1.2, 160, 60),
    }
    rows = []
    for name, (c0, c1, m0, m1) in procs.items():
        cpu = max(c0 + c1 * b + c0 * 0.25 * float(_noise(f"p_{name}", t, 30)[0]), 0.1)
        mem = m0 + m1 * b + m0 * 0.04 * float(_noise(f"pm_{name}", t, 300)[0])
        rows.append({"process": name, "cpu_pct": cpu, "mem_mb": mem})
    return pd.DataFrame(rows)
