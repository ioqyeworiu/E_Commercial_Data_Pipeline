"""
S2a raw -> bronze bằng Spark cho benchmark: chạy ĐÚNG file job đã deploy trong container
  <etl-dir>/load_bronze_product_snapshot.py  hoặc  load_bronze_review_snapshot.py
(cùng preprocessing_func đã deploy), chỉ thay database trong JDBC URL bằng --db. Không chép logic -> không lệch bản thật.
  spark-submit ... load_bronze_bench.py --kind product --db bench_warehouse --metrics /opt/spark/metrics/bench/r1/1M

Cờ thử tối ưu (lượt o1, scripts/32_run_opt.sh), mặc định TẮT -> không vá gì, hành vi giống hệt r1:
  --batchsize B    thêm option("batchsize", B) cho lệnh ghi JDBC (job gốc không đặt -> Spark dùng 1000 dòng / INSERT) ;
  --partitions N   đọc JDBC thành N partition = N task song song, mỗi task một phần url_id:
                   predicates "cityHash64(url_id) % N = i" (job gốc đọc 1 partition -> 1 task làm hết).
Hai cờ được áp bằng cách vá tạm thời DataFrameReader / DataFrameWriter của pyspark TRƯỚC khi exec job,
nên phần chuẩn hóa vẫn là đúng file đã deploy.
"""
import argparse
import hashlib
import json
import os
import sys
import time

ap = argparse.ArgumentParser()
ap.add_argument("--kind", choices=["product", "review"], required=True)
ap.add_argument("--db", default="bench_warehouse")
ap.add_argument("--etl-dir", default="/opt/spark/work-dir/spark_job/ETL/b_bronze")
ap.add_argument("--metrics", required=True)
ap.add_argument("--batchsize", type=int, default=None)
ap.add_argument("--partitions", type=int, default=1)
a = ap.parse_args()

path = os.path.join(a.etl_dir, f"load_bronze_{a.kind}_snapshot.py")
src = open(path, encoding="utf-8").read()
old = "clickhouse-server:8123/ecommercial_warehouse"
if src.count(old) != 1:
    raise SystemExit(f"{path}: không tìm thấy đúng 1 lần '{old}' — job gốc đã đổi, kiểm tra lại wrapper")
src = src.replace(old, f"clickhouse-server:8123/{a.db}")
sys.path.insert(0, a.etl_dir)                       # để 'from preprocessing_func... import *' như khi chạy từ b_bronze/
os.makedirs(a.metrics, exist_ok=True)

patched = []
if a.batchsize or a.partitions > 1:
    from pyspark.sql.readwriter import DataFrameReader, DataFrameWriter

    _r_option, _r_load, _w_save = DataFrameReader.option, DataFrameReader.load, DataFrameWriter.save

    def _option(self, key, value):
        self.__dict__.setdefault("_bench_opts", {})[str(key).lower()] = value
        return _r_option(self, key, value)

    def _load(self, path=None, format=None, schema=None, **options):
        o = self.__dict__.get("_bench_opts", {})
        if a.partitions > 1 and str(o.get("url", "")).startswith("jdbc:"):
            # reader MỚI: reader cũ đã có option query/dbtable, gọi .jdbc() trên nó sẽ bị Spark từ chối
            table = o["dbtable"] if "dbtable" in o else f"({o['query']}) AS bench_t"
            preds = [f"cityHash64(url_id) % {a.partitions} = {i}" for i in range(a.partitions)]
            props = {k: str(o[k]) for k in ("driver", "user", "password") if k in o}
            print(f"[bench] JDBC đọc {len(preds)} partition: {preds}", flush=True)
            return self._spark.read.jdbc(o["url"], table, predicates=preds, properties=props)
        return _r_load(self, path, format, schema, **options)

    def _save(self, path=None, format=None, mode=None, partitionBy=None, **options):
        if a.batchsize:
            self.option("batchsize", a.batchsize)
            print(f"[bench] JDBC ghi batchsize={a.batchsize}", flush=True)
        return _w_save(self, path, format, mode, partitionBy, **options)

    DataFrameReader.option, DataFrameReader.load, DataFrameWriter.save = _option, _load, _save
    patched = [n for n, on in (("batchsize", a.batchsize), ("partitions", a.partitions > 1)) if on]

t0 = time.time()
g = {"__name__": "__main__", "__file__": path}
exec(compile(src, path, "exec"), g)
el = time.time() - t0
summary = {"kind": a.kind, "engine": "spark", "seconds": round(el, 2), "job_file": path,
           "job_md5": hashlib.md5(open(path, "rb").read()).hexdigest(),
           "batchsize": a.batchsize, "partitions": a.partitions, "patched": patched}
json.dump(summary, open(os.path.join(a.metrics, f"bronze_spark_{a.kind}_summary.json"), "w"), indent=1)
print(json.dumps(summary), flush=True)
g["spark"].stop()
