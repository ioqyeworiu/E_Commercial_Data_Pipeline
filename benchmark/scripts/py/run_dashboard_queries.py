"""
S6 phục vụ: chạy 43 truy vấn dashboard trên database benchmark, mỗi truy vấn BENCH_REPEAT lần (không cache),
tham số lấy từ dữ liệu giống smoke_test.py. Chạy TRONG container streamlit_dashboard qua stdin:
  docker exec -i -e CLICKHOUSE_DB=bench_warehouse -e BENCH_REPEAT=3 -w /app streamlit_dashboard python - < run_dashboard_queries.py
In CSV ra stdout: scenario,qid,title,run,seconds,rows,error
"""
import csv
import datetime as dt
import logging
import os
import sys
import time
import warnings

warnings.filterwarnings("ignore")
sys.path.insert(0, "/app")
for name in ("streamlit", "streamlit.runtime", "streamlit.runtime.caching"):
    logging.getLogger(name).setLevel(logging.ERROR)

from core import queries as Q            # noqa: E402
from core.sql_catalog import catalog     # noqa: E402

REPEAT = int(os.getenv("BENCH_REPEAT", "3"))
cat = catalog()
d_min, d_max, _ = Q.date_bounds()
top = Q.search_products("", "", 1)
cats = Q.category_options()
base = {"date_from": max(d_min, d_max - dt.timedelta(days=15)), "date_to": d_max,
        "sale_event": (Q.sale_events() or [""])[0], "product_id": int(top.product_id.iloc[0])}
w = csv.writer(sys.stdout, lineterminator="\n")
w.writerow(["scenario", "qid", "title", "run", "seconds", "rows", "error"])
# kịch bản 2: lọc theo danh mục cấp 1 đầu tiên (bỏ nếu dữ liệu chưa có danh mục nào, vd mức thử 100k)
for label, cat_l1 in (("all", ""),) + ((("category", cats[0]),) if cats else ()):
    flt = dict(base, category_l1=cat_l1)
    for qid in sorted(cat.queries, key=lambda s: tuple(int(p) for p in s.split("."))):
        q = cat[qid]
        if cat_l1 and "category_l1" not in q.params:
            continue
        params = tuple(sorted((k, Q._coerce(flt[k], typ)) for k, typ in q.params.items()))
        for run in range(1, REPEAT + 1):
            t0 = time.perf_counter()
            try:
                df = Q._query.__wrapped__(q.sql, params)      # bỏ qua st.cache_data -> đo thật mỗi lần
                w.writerow([label, qid, q.title[:80], run, round(time.perf_counter() - t0, 4), len(df), ""])
            except Exception as exc:                          # noqa: BLE001
                w.writerow([label, qid, q.title[:80], run, round(time.perf_counter() - t0, 4), 0, str(exc)[:200]])
        sys.stdout.flush()
