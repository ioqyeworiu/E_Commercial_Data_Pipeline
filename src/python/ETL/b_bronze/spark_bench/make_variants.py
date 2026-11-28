"""Tạo 4 biến thể job bronze product cho thử nghiệm tài nguyên Spark (BRONZE_SPARK_RESOURCE_TEST.md).

  A  : bản đang deploy trong spark_master (dropDuplicates)        <- variants/deployed/ (docker cp ra)
  B1 : bản commit HEAD, loại trùng trong ClickHouse theo cityHash64 <- git show HEAD:...
  B2 : bản local chưa commit, loại trùng so chuỗi idempotency_key  <- src/python/ETL/b_bronze/
  C  : B1 + đọc JDBC thành 2 partition (predicates theo cityHash64(url_id) % 2)

Mọi bản đều đổi bảng đích sang bronze_product_snapshot__sparkbench (không đụng bronze thật).
Kết quả: variants/<mã>/load_bronze_product_snapshot.py + preprocessing_func/ (copy y nguyên).
Chạy: python src/python/ETL/b_bronze/spark_bench/make_variants.py
"""
import pathlib
import shutil
import subprocess

HERE = pathlib.Path(__file__).resolve().parent
BRONZE = HERE.parent
REPO = BRONZE.parents[2]
JOB = "load_bronze_product_snapshot.py"
TARGET_OLD = 'CLICKHOUSE_BRONZE_TABLE = "bronze_product_snapshot"'
TARGET_NEW = 'CLICKHOUSE_BRONZE_TABLE = "bronze_product_snapshot__sparkbench"'

READ_OLD = '''raw_product_snapshot_df = (
    spark.read.format("jdbc")
    .option("url", CLICKHOUSE_URL)
    .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
    .option("query", RAW_DEDUP_QUERY)   # đã loại trùng -> không cần dropDuplicates
    .option("user", CLICKHOUSE_USER)
    .option("password", CLICKHOUSE_PASSWORD)
    .load()
)'''
# Bản trùng có cùng url_id (idempotency_key = sha2(url_id || observed_at)) -> mỗi nhóm trùng nằm gọn
# trong 1 partition, nên ghép 2 partition lại vẫn đúng bằng kết quả loại trùng toàn bộ.
READ_C = '''# [bench C] đọc 2 partition song song: Spark sinh 2 câu SELECT ... FROM (RAW_DEDUP_QUERY) WHERE <predicate>
raw_product_snapshot_df = spark.read.jdbc(
    url=CLICKHOUSE_URL,
    table=f"({RAW_DEDUP_QUERY}) AS raw_dedup",
    predicates=["cityHash64(url_id) % 2 = 0", "cityHash64(url_id) % 2 = 1"],
    properties={"driver": "com.clickhouse.jdbc.ClickHouseDriver",
                "user": CLICKHOUSE_USER, "password": CLICKHOUSE_PASSWORD},
)'''


def write_variant(code: str, src_pre: pathlib.Path, name: str, expect: str) -> None:
    assert code.count(TARGET_OLD) == 1, f"{name}: không thấy dòng bảng đích"
    assert expect in code, f"{name}: không thấy '{expect}'"
    out = HERE / "variants" / name
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    (out / JOB).write_text(code.replace(TARGET_OLD, TARGET_NEW), encoding="utf-8")
    shutil.copytree(src_pre, out / "preprocessing_func")
    print(f"{name}: {out / JOB}")


deployed = (HERE / "variants" / "deployed" / JOB).read_text(encoding="utf-8")
head = subprocess.run(["git", "-C", str(REPO), "show", f"HEAD:src/python/ETL/b_bronze/{JOB}"],
                      capture_output=True, check=True).stdout.decode("utf-8")
local = (BRONZE / JOB).read_text(encoding="utf-8")

write_variant(deployed, HERE / "variants" / "deployed" / "preprocessing_func", "A", ".dropDuplicates(")
write_variant(head, BRONZE / "preprocessing_func", "B1", "cityHash64(idempotency_key) NOT IN")
write_variant(local, BRONZE / "preprocessing_func", "B2", "WHERE idempotency_key NOT IN")
assert head.count(READ_OLD) == 1, "C: khối đọc JDBC của bản HEAD đã đổi, sửa READ_OLD"
write_variant(head.replace(READ_OLD, READ_C), BRONZE / "preprocessing_func", "C", "predicates=")
