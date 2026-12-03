"""
S1 Kafka -> ClickHouse raw cho benchmark. Logic biến đổi CHÉP NGUYÊN từ
  src/python/ETL/a_raw/load_raw_product_snapshot.py  (--kind product)
  src/python/ETL/a_raw/load_raw_review_snapshot.py   (--kind review)
Chỉ khác phần I/O:
  - database ClickHouse = --db (bench_warehouse), topic = bench_*, checkpoint riêng cho từng lượt chạy ;
  - maxOffsetsPerTrigger (--max-offsets) để đo backlog / lag có kiểm soát ;
  - dừng đúng offset của mức: lọc (partition, offset) < offset kết thúc của mức rồi bỏ 2 cột này ;
    job tự stop khi mọi partition đã xử lý tới offset kết thúc (batch cuối có thể đọc dư tối đa --max-offsets
    message rồi bị lọc bỏ) ;
  - state store RocksDB (--state rocksdb, mặc định) hoặc HDFS mặc định của Spark (--state hdfs, lượt đối chứng) ;
  - listener ghi toàn bộ progress JSONL -> --metrics.
Cờ thử tối ưu (lượt o1, scripts/32_run_opt.sh), mặc định TẮT -> hành vi giống hệt r1:
  --changelog          RocksDB changelog checkpointing: mỗi batch chỉ ghi file changelog nhỏ lên checkpoint,
                       snapshot SST tải lên nền (r1: mỗi batch đồng bộ toàn bộ file SST qua bind mount) ;
  --no-dedup           bỏ dropDuplicates (không shuffle, không state store) — bronze vẫn loại trùng theo idempotency_key ;
  --min-partitions N   option minPartitions của nguồn Kafka: chia 3 partition Kafka thành N task Spark ;
  --jdbc-batchsize B   số dòng tối đa / INSERT (mặc định 50000 như job a_raw thật). Driver ClickHouse JDBC 0.8.3 dựng
                       cả batch thành MỘT chuỗi SQL trong heap executor (PreparedStatementImpl.executeBatch ->
                       StringBuilder): với executor 500m, INSERT 50k dòng ~1,2 KB bị OutOfMemoryError (o1 02/12, R3).
Chạy (trong spark_master, từ /opt/spark/work-dir/spark_job/benchmark):
  spark-submit ... load_raw_bench.py --kind product --level 1M --levels-json /opt/spark/bench/kafka_levels.json \
      --run r1 --metrics /opt/spark/metrics/bench/r1/1M
"""
import argparse
import json
import os
import time

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from bench_progress_listener import BenchProgressListener

ap = argparse.ArgumentParser()
ap.add_argument("--kind", choices=["product", "review"], required=True)
ap.add_argument("--level", required=True)
ap.add_argument("--levels-json", required=True)
ap.add_argument("--db", default="bench_warehouse")
ap.add_argument("--run", required=True)
ap.add_argument("--metrics", required=True)
ap.add_argument("--max-offsets", type=int, default=None)
ap.add_argument("--state", choices=["rocksdb", "hdfs"], default="rocksdb")
ap.add_argument("--shuffle-partitions", type=int, default=4)
ap.add_argument("--trigger", default="10 seconds")
ap.add_argument("--checkpoint-root", default="file:///opt/spark/checkpoints/bench")
ap.add_argument("--timeout-min", type=float, default=240)
# kiểm thử idempotency (40_idempotency_test.sh): driver chết NGAY SAU khi ghi xong batch N vào ClickHouse,
# trước khi Spark ghi commits/N -> chạy lại cùng checkpoint thì batch N bị xử lý + ghi lại (at-least-once)
ap.add_argument("--fail-after-batch", type=int, default=None)
ap.add_argument("--changelog", action="store_true")
ap.add_argument("--no-dedup", action="store_true")
ap.add_argument("--min-partitions", type=int, default=None)
ap.add_argument("--jdbc-batchsize", type=int, default=50000)
a = ap.parse_args()

L = json.load(open(a.levels_json, encoding="utf-8"))
lv = L["levels"][a.level]
TOPIC = L["product_topic"] if a.kind == "product" else L["review_topic"]
LEVEL_END = lv["product_end_offsets"] if a.kind == "product" else lv["review_end_offsets"]
MAX_OFFSETS = a.max_offsets or (100_000 if a.kind == "product" else 50_000)
os.makedirs(a.metrics, exist_ok=True)

CLICKHOUSE_URL = f"jdbc:clickhouse://clickhouse-server:8123/{a.db}"
CLICKHOUSE_TABLE = "raw_product_snapshot" if a.kind == "product" else "raw_user_review"
CLICKHOUSE_USER = "clickhouse"
CLICKHOUSE_PASSWORD = "123456"

spark = (SparkSession.builder.appName(f"bench {a.run} {a.level} raw {a.kind}")
         .config("spark.sql.shuffle.partitions", a.shuffle_partitions)
         .getOrCreate())
if a.state == "rocksdb":
    spark.conf.set("spark.sql.streaming.stateStore.providerClass",
                   "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
    if a.changelog:
        spark.conf.set("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
listener = BenchProgressListener(os.path.join(a.metrics, f"raw_{a.kind}_progress.jsonl"), LEVEL_END)
spark.streams.addListener(listener)

reader = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka-1:9092")
          .option("subscribe", TOPIC)
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", MAX_OFFSETS))
if a.min_partitions:
    reader = reader.option("minPartitions", a.min_partitions)
src = reader.load()
# chỉ lấy message thuộc mức: (partition, offset) < offset kết thúc của mức trên partition đó
in_level = None
for p, e in LEVEL_END.items():
    cond = (F.col("partition") == int(p)) & (F.col("offset") < int(e))
    in_level = cond if in_level is None else (in_level | cond)
src = src.where(in_level)

if a.kind == "product":
    # ---- chép nguyên từ a_raw/load_raw_product_snapshot.py ----
    idempotency_cols = ["url_id", "observed_at"]
    product_snapshot_schema = StructType([StructField(c, StringType(), True) for c in [
        "urlId", "title", "brand", "price", "discount", "sellPrice", "sold", "productRate", "productRateCount",
        "categoryTree", "brandOrigin", "madeIn", "warranty", "description", "seller", "sellerRate",
        "sellerRateCount", "additionalInfo", "observed_at"]])
    records_df = src.selectExpr("CAST(value AS STRING) AS message")
    records = records_df.select(F.from_json("message", product_snapshot_schema).alias("data")) \
        .select("data.*") \
        .withColumn("ingestion_time", F.current_timestamp())
    saved = records.select(
        F.trim(records.urlId).alias("url_id"),
        F.trim(records.title).alias("title"),
        F.trim(records.brand).alias("brand"),
        F.trim(records.price).alias("price"),
        F.trim(records.discount).alias("discount"),
        F.trim(records.sellPrice).alias("sell_price"),
        F.trim(records.sold).alias("sold"),
        F.trim(records.productRate).alias("product_rate"),
        F.trim(records.productRateCount).alias("product_rate_cnt"),
        F.trim(records.categoryTree).alias("category_tree"),
        F.trim(records.brandOrigin).alias("brand_origin"),
        F.trim(records.madeIn).alias("made_in"),
        F.trim(records.warranty).alias("warranty"),
        F.trim(records.description).alias("description"),
        F.trim(records.seller).alias("seller"),
        F.trim(records.sellerRate).alias("seller_rate"),
        F.trim(records.sellerRateCount).alias("seller_rate_cnt"),
        F.trim(records.additionalInfo).alias("additional_info"),
        F.trim(records.observed_at).alias("observed_at"),
        records.ingestion_time.alias("ingested_at"),
    )
else:
    # ---- chép nguyên từ a_raw/load_raw_review_snapshot.py ----
    idempotency_cols = ["url_id", "user_name", "comment", "star_score", "prod_properties"]
    user_review_schema = StructType([StructField(c, StringType(), True) for c in [
        "user_name", "joined_duration", "Đã viết", "Đã nhận", "star_score", "status", "comment", "images_urls",
        "rate_time", "use_time", "prod_properties", "observed_at"]])
    df = src.selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
    parsed_df = df.select("key", F.from_json("value", user_review_schema).alias("value")).select("key", "value.*") \
        .withColumn("ingestion_time", F.current_timestamp())
    saved = parsed_df.select(
        F.trim(parsed_df.key).alias("url_id"),
        F.trim(parsed_df.user_name).alias("user_name"),
        F.trim(parsed_df.joined_duration).alias("joined_duration"),
        F.trim(F.col("Đã viết")).alias("reviewed"),
        F.trim(F.col("Đã nhận")).alias("thank_received"),
        F.trim(parsed_df.star_score).alias("star_score"),
        F.trim(parsed_df.status).alias("status"),
        F.trim(parsed_df.comment).alias("comment"),
        F.trim(parsed_df.images_urls).alias("images_urls"),
        F.trim(parsed_df.rate_time).alias("rated_at"),
        F.trim(parsed_df.use_time).alias("use_time"),
        F.trim(parsed_df.prod_properties).alias("prod_properties"),
        F.trim(parsed_df.observed_at).alias("observed_at"),
        parsed_df.ingestion_time.alias("ingested_at"),
    )
saved = saved.withColumn("idempotency_key", F.sha2(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("<NULL>"))
                                                                          for c in idempotency_cols]), 256))
if not a.no_dedup:
    saved = saved.dropDuplicates(["idempotency_key"])

batch_log = open(os.path.join(a.metrics, f"raw_{a.kind}_sink.csv"), "a", encoding="utf-8")
if batch_log.tell() == 0:
    batch_log.write("batch_id,start_ms,end_ms,rows_written\n")


def write_to_clickhouse(batch_df, batch_id):
    t0 = int(time.time() * 1000)
    (batch_df.write.format("jdbc")
     .option("url", CLICKHOUSE_URL)
     .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
     .option("dbtable", CLICKHOUSE_TABLE)
     .option("user", CLICKHOUSE_USER)
     .option("password", CLICKHOUSE_PASSWORD)
     .option("batchsize", a.jdbc_batchsize)
     .mode("append")
     .save())
    batch_log.write(f"{batch_id},{t0},{int(time.time() * 1000)},\n")
    batch_log.flush()
    if a.fail_after_batch is not None and batch_id == a.fail_after_batch:
        print(f"INJECTED CRASH: đã ghi batch {batch_id} vào ClickHouse, thoát trước khi commit", flush=True)
        os._exit(17)


t_start = time.time()
query = (saved.writeStream
         .foreachBatch(write_to_clickhouse)
         .option("checkpointLocation", f"{a.checkpoint_root}/{a.run}_{a.level}_raw_{a.kind}_ck")
         .trigger(processingTime=a.trigger)
         .outputMode("append")
         .start())
while not listener.done.is_set():
    if time.time() - t_start > a.timeout_min * 60:
        print("TIMEOUT", flush=True)
        break
    listener.done.wait(2)
query.stop()
el = time.time() - t_start
level_msgs = sum(int(v) for v in LEVEL_END.values())
# rows_per_s = message THUỘC MỨC / thời gian (batch cuối có thể đọc dư tới max_offsets message rồi lọc bỏ,
# nên input_rows_read của Spark >= level_messages)
summary = {"kind": a.kind, "level": a.level, "run": a.run, "state": a.state, "max_offsets": MAX_OFFSETS,
           "dedup": not a.no_dedup, "changelog": a.changelog, "min_partitions": a.min_partitions,
           "jdbc_batchsize": a.jdbc_batchsize,
           "level_end": LEVEL_END, "level_messages": level_msgs, "seconds": round(el, 2),
           "batches_with_data": listener.batches, "input_rows_read": listener.rows,
           "completed": listener.reached_end, "error": (listener.error or "")[:2000] or None,
           "rows_per_s": round(level_msgs / el, 1) if el else None}
json.dump(summary, open(os.path.join(a.metrics, f"raw_{a.kind}_summary.json"), "w"), indent=1)
print(json.dumps(summary)[:3000], flush=True)
spark.stop()
if not listener.reached_end:   # query chết / timeout -> exit khác 0 để 30_run_level.sh dừng stage
    raise SystemExit(f"raw {a.kind} {a.level}: CHƯA xử lý hết mức (error={str(listener.error)[:300]})")
