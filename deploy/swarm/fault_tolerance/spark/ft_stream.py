"""ft_stream.py - job Structured Streaming cho thử nghiệm chịu lỗi (README.md, nhóm G).

Kafka topic ft_stream -> ClickHouse ft_test.spark_sink, mỗi bản ghi Kafka thành 1 dòng (partition, offset).
(partition, offset) là khóa tự nhiên:
    count() - uniqExact(partition, offset)  = số dòng trùng
    tổng end offset của topic - uniqExact    = số bản ghi chưa ghi / bị mất
written_at có 1 giá trị cho mỗi lần ghi micro-batch -> khoảng nghỉ giữa các lần ghi = stream bị gián đoạn.
Cấu hình đọc từ ft.env (submit.sh nạp): FT_KAFKA_BOOTSTRAP, FT_TOPIC, FT_CH_URL, FT_CRED_DIR, FT_CHECKPOINT.
"""
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BOOT = os.environ.get("FT_KAFKA_BOOTSTRAP", "kafka-1:9093,kafka-2:9093,kafka-3:9093")
TOPIC = os.environ.get("FT_TOPIC", "ft_stream")
CH_URL = os.environ.get("FT_CH_URL", "jdbc:clickhouse://clickhouse-1:8123/ft_test")
CRED_DIR = Path(os.environ.get("FT_CRED_DIR", "/opt/spark/checkpoints/_ft/cred"))
CHECKPOINT = os.environ.get("FT_CHECKPOINT", "file:///opt/spark/checkpoints/_ft/ck_ft_stream")
USER = (CRED_DIR / "user").read_text(encoding="utf-8").strip()
PASSWORD = (CRED_DIR / "password").read_text(encoding="utf-8").strip()

spark = SparkSession.builder.appName("ft_stream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

source = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOT)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .option("maxOffsetsPerTrigger", int(os.environ.get("FT_MAX_OFFSETS", "20000")))
    .load()
    .select(
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
    )
)


def write_batch(df, batch_id):
    (
        df.withColumn("batch_id", F.lit(batch_id).cast("long"))
        .withColumn("written_at", F.current_timestamp())
        .write.format("jdbc")
        .option("url", CH_URL)
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
        .option("dbtable", "spark_sink")
        .option("user", USER)
        .option("password", PASSWORD)
        .option("batchsize", 20000)
        .mode("append")
        .save()
    )
    print(f"[ft_stream] batch {batch_id} ghi xong", flush=True)


query = (
    source.writeStream.foreachBatch(write_batch)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime=os.environ.get("FT_TRIGGER", "5 seconds"))
    .start()
)
query.awaitTermination()
