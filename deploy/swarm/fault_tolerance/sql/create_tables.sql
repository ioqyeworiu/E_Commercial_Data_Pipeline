-- =============================================================================
-- create_tables.sql - bảng thử nghiệm, chạy 1 LẦN trên clickhouse-1 (sau create_database.sql trên cả 3).
-- Ghi rõ ReplicatedMergeTree (không tham số, dùng default_replica_path/name ở config.d/11-keeper.xml)
-- để phép thử không phụ thuộc việc MergeTree có được tự đổi sang Replicated hay không.
-- =============================================================================

-- probe: ft-write chèn 1 dòng/giây vào clickhouse-1. (run, seq) duy nhất -> đếm mất / trùng.
CREATE TABLE IF NOT EXISTS ft_test.probe
(
    ts      DateTime64(3),
    run     LowCardinality(String),
    seq     UInt64,
    writer  LowCardinality(String)
)
ENGINE = ReplicatedMergeTree
ORDER BY (run, seq);

-- spark_sink: job spark/ft_stream.py ghi mỗi bản ghi Kafka thành 1 dòng.
-- (kafka_partition, kafka_offset) là khóa tự nhiên: count() - uniqExact(...) = số dòng trùng.
-- written_at = giờ của micro-batch (driver) -> khoảng nghỉ giữa các batch = stream bị gián đoạn.
CREATE TABLE IF NOT EXISTS ft_test.spark_sink
(
    kafka_partition Int32,
    kafka_offset    Int64,
    kafka_ts        DateTime64(3),
    batch_id        Int64,
    written_at      DateTime64(3)
)
ENGINE = ReplicatedMergeTree
ORDER BY (kafka_partition, kafka_offset);
