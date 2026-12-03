"""Hằng số, thời gian, đọc seed và tiện ích dùng chung của bộ sinh."""
import json
import os
import unicodedata
import zlib
from datetime import datetime, timedelta

import numpy as np

from .formats import VN

# ----------------------------------------------------------------------------- khung thời gian
T0 = datetime(2026, 9, 1, tzinfo=VN)                     # 2026-09-01 00:00 +07:00
DAYS = 88                                                # -> 2026-11-27 hết ngày
H = DAYS * 24                                            # số giờ trong khung
T0_US = int(T0.timestamp() * 1_000_000)
END_US = T0_US + H * 3_600_000_000
HOUR_US = 3_600_000_000

# Ngày sale theo gold_dim_date: ngày đôi + Black Friday (thứ Sáu sau thứ Năm thứ 4 của tháng 11 = 27/11/2026)
SALE_DAYS = {"9.9": 8, "10.10": 39, "11.11": 71, "Black Friday": 87}      # chỉ số ngày tính từ T0
# Crawler ngừng 10 giờ (một ngày "không tin cậy" cho mart_kpi_daily.is_reliable_day)
OUTAGE_H = (47 * 24 + 1, 47 * 24 + 11)                   # 2026-10-18 01:00 -> 11:00

# Hệ số theo thứ (thứ Hai = 0) và theo giờ trong ngày — mua sắm online VN: tối và cuối tuần cao hơn
DOW = np.array([0.96, 0.95, 0.97, 0.98, 1.01, 1.06, 1.07])
HOD = np.array([0.35, 0.25, 0.18, 0.15, 0.15, 0.25, 0.45, 0.70, 0.90, 1.05, 1.15, 1.20,
                1.25, 1.10, 1.05, 1.05, 1.05, 1.10, 1.20, 1.35, 1.55, 1.70, 1.45, 0.90])
HOD = HOD / HOD.mean()


def hour_profile():
    """g(h) trung bình 1 trên toàn khung: thứ x giờ."""
    h = np.arange(H)
    dow0 = T0.weekday()
    g = DOW[(dow0 + h // 24) % 7] * HOD[h % 24]
    return g / g.mean()


def sale_hours(day_idx):
    return day_idx * 24, day_idx * 24 + 24


# ----------------------------------------------------------------------------- rng / hash
def rng_for(seed, *keys):
    """RNG tất định theo (SEED, khóa...) -> chia tiến trình song song vẫn ra cùng dữ liệu."""
    parts = [int(seed)] + [k if isinstance(k, int) else zlib.crc32(str(k).encode()) for k in keys]
    return np.random.default_rng(parts)


def h01(*keys):
    """hash -> [0, 1) ổn định (chọn review 'hiển thị', bản gửi lặp...)."""
    return zlib.crc32("|".join(map(str, keys)).encode()) / 4294967296.0


# ----------------------------------------------------------------------------- seed
def load_seed(seed_dir):
    out = {}
    for name in ("seed_summary", "categories", "brands", "sellers", "reviews", "comments"):
        with open(os.path.join(seed_dir, name + ".json"), encoding="utf-8") as f:
            out[name] = json.load(f)
    return out


def quantile_sampler(qdict, rng, size, log=True, lo=None, hi=None):
    """Lấy mẫu từ hàm phân vị nội suy tuyến tính (trên log nếu log=True) qua các điểm {p: giá trị}."""
    ps = np.array(sorted(float(k) for k in qdict))
    vs = np.array([float(qdict[str(p)] if str(p) in qdict else qdict[repr(p)]) for p in ps])
    ps = np.concatenate([[0.0], ps, [1.0]])
    v0 = vs[0] * 0.5 if lo is None else lo
    v1 = vs[-1] * 1.6 if hi is None else hi
    vs = np.concatenate([[v0], vs, [v1]])
    u = rng.random(size)
    if log:
        vs = np.log(np.maximum(vs, 1e-9))
        return np.exp(np.interp(u, ps, vs))
    return np.interp(u, ps, vs)


def weighted_choice(rng, items, weights, size=None):
    w = np.asarray(weights, dtype=float)
    w = w / w.sum()
    idx = rng.choice(len(items), size=size, p=w)
    return idx


def strip_accents(s):
    s = unicodedata.normalize("NFD", s.replace("đ", "d").replace("Đ", "D"))
    return unicodedata.normalize("NFC", "".join(ch for ch in s if unicodedata.category(ch) != "Mn"))


def official_regex_match(name):
    """Cùng quy tắc với gold 04_load_gold_dim_seller: match(norm, 'official|chính hãng|^tiki trading$')."""
    n = " ".join((name or "").lower().split())
    return "official" in n or "chính hãng" in n or n == "tiki trading"


def tiki_round(x, style):
    """Làm tròn giá kiểu Tiki. style 0: xx9.000 / x99.000 ; 1: tròn nghìn ; 2: tròn trăm (sách, giá bìa x %)."""
    x = float(max(x, 1000.0))
    if style == 2:
        return round(x / 100.0) * 100
    if style == 1 or x < 20000:
        return round(x / 1000.0) * 1000
    if x < 1_000_000:
        k = round(x / 10000.0) * 10000 - 1000            # 189.000, 249.000
        return max(k, 9000)
    return round(x / 100000.0) * 100000 - 10000          # 1.290.000, 6.690.000


def ts_to_hour(ts_us):
    return int((ts_us - T0_US) // HOUR_US)


def iso_day(d):
    return (T0 + timedelta(days=d)).date().isoformat()
