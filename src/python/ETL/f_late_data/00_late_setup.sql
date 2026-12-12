-- Chuẩn bị luồng dữ liệu muộn, chỉ thêm cột và bảng, chạy lại được

-- 1) raw.processed_at: NULL = chưa vào bronze
ALTER TABLE raw_product_snapshot
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
ALTER TABLE raw_user_review
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;

-- Setting cho lightweight UPDATE gán processed_at
ALTER TABLE raw_product_snapshot
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE raw_user_review
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;

-- 2) Bảng tạm dữ liệu muộn, cấu trúc giống hệt raw
CREATE TABLE IF NOT EXISTS late_raw_product_snapshot AS raw_product_snapshot;
CREATE TABLE IF NOT EXISTS late_raw_user_review AS raw_user_review;
-- Thêm processed_at nếu bảng tạm tạo trước khi raw có cột này
ALTER TABLE late_raw_product_snapshot
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
ALTER TABLE late_raw_user_review
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;

-- 3) Bảng stage của loader bronze theo ngày
CREATE TABLE IF NOT EXISTS bronze_product_snapshot__day_stage AS raw_product_snapshot;
CREATE TABLE IF NOT EXISTS bronze_user_review__day_stage AS raw_user_review;

-- 4) Log dữ liệu muộn: 1 dòng mỗi bảng, ngày ingest, ngày quan sát
CREATE TABLE IF NOT EXISTS late_data_log (
    table_name LowCardinality(String),                -- raw_product_snapshot | raw_user_review
    ingest_date Date,                                 -- toDate(ingested_at): ngày ClickHouse nhận dòng
    observed_date Date,                               -- ngày quan sát (bronze_observed_date)
    late_days UInt16,                                 -- ingest_date - observed_date (>= 1)
    late_rows UInt64,                                 -- số dòng raw đến muộn (gồm cả bản trùng)
    late_keys UInt64,                                 -- số idempotency_key khác nhau
    inserted_keys UInt64,                             -- số key lần này mới ghi vào bronze
    already_in_bronze UInt64,                         -- số key đã có trong bronze từ trước (Kafka gửi lại...)
    min_late_seconds Int64,                           -- ingested_at - observed_at nhỏ nhất (giây)
    max_late_seconds Int64,                           -- ingested_at - observed_at lớn nhất (giây)
    processed_at DateTime('Asia/Ho_Chi_Minh'),        -- = raw.processed_at = bronze.ingested_at của lần xử lý
    logged_at DateTime('Asia/Ho_Chi_Minh') DEFAULT now('Asia/Ho_Chi_Minh')
)
ENGINE = MergeTree
ORDER BY (table_name, ingest_date, observed_date, processed_at);
