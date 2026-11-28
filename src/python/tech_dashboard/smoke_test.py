"""Kiểm tra nhanh: tính nhất quán của số liệu giả và 4 trang chạy không lỗi ở mọi khoảng thời gian.

Chạy:  python smoke_test.py
"""
import sys

import numpy as np
from streamlit.testing.v1 import AppTest

from core import data_source as ds
from core import mock_data as mock

PAGES = ["views/1_overview.py", "views/2_cpu_ram.py", "views/3_disk.py", "views/4_containers.py"]
failures: list[str] = []


def check(ok: bool, name: str) -> None:
    print(("PASS " if ok else "FAIL ") + name)
    if not ok:
        failures.append(name)


now = ds.now_ts()
week = ds.history("7 ngày", now)
check(np.allclose(week[["ram_used_gb", "ram_cache_gb", "ram_free_gb"]].sum(axis=1), ds.RAM_TOTAL_GB),
      "RAM: used + cache + free = tổng")
check(all(week[c].between(0, 100).all() for c in week.columns if c.endswith("_pct") or c.startswith("core_")),
      "mọi chỉ số % nằm trong 0..100")
for key, disk in ds.DISKS.items():
    check(week[f"disk_{key}_used_gb"].between(0, disk["total_gb"]).all(), f"ổ {key}: không vượt sức chứa")
t = np.arange(now - 3600, now + 1, ds.SAMPLE_S)
check(mock.host_metrics(t).equals(mock.host_metrics(t)), "cùng mốc thời gian -> cùng số liệu")
later = mock.host_metrics(t + 60)
check(np.allclose(mock.host_metrics(t)["cpu_pct"].iloc[6:], later["cpu_pct"].iloc[:-6]),
      "lịch sử không đổi khi thời gian trôi")

# app.py chạy trang mặc định ; sau đó switch_page sang từng trang
for page in PAGES:
    for range_key in ds.RANGES:
        at = AppTest.from_file("app.py", default_timeout=60)
        at.session_state["range_key"] = range_key
        at.run()
        at.switch_page(page).run()
        errors = [str(e.value) for e in at.exception] + [str(e.value) for e in at.error]
        check(not errors and len(at.metric) + len(at.markdown) > 0,
              f"{page} [{range_key}]" + (f": {errors}" if errors else ""))

print(f"\n{len(failures)} lỗi")
sys.exit(1 if failures else 0)
