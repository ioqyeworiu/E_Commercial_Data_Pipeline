-- =====================================================================================
-- f_late_data / 00: chuẩn bị cho luồng dữ liệu đến muộn. Chạy 1 lần (chạy lại bao nhiêu lần cũng được).
-- Cần chạy ../b_bronze/sql/bronze_udf.sql trước (hàm bronze_is_late, bronze_observed_date và các hàm chuẩn hoá).
--
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery < src/python/ETL/f_late_data/00_late_setup.sql
-- hoặc: bash src/python/ETL/f_late_data/run_late_data.sh setup
--
-- Chỉ THÊM: 1 cột cho raw, 4 bảng tạm, 1 bảng log. Không xóa hay sửa dữ liệu nào.
-- Các bảng tạm tạo 1 lần và giữ lâu dài: sau mỗi lần xử lý chỉ TRUNCATE, không DROP.
-- =====================================================================================

-- 1) raw.processed_at: NULL = chưa vào bronze ; có giá trị = thời điểm dòng được nạp vào bronze.
--    Job Spark raw streaming ghi theo tên cột nên dòng mới tự nhận NULL, không phải sửa job.
ALTER TABLE raw_product_snapshot
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
ALTER TABLE raw_user_review
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;

--    Gán processed_at bằng lightweight UPDATE (chỉ ghi patch part) thay cho ALTER TABLE ... UPDATE (viết lại mọi part).
--    Lightweight UPDATE cần 2 setting này. Tắt lại được bằng MODIFY SETTING ... = 0, dữ liệu không đổi.
ALTER TABLE raw_product_snapshot
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;
ALTER TABLE raw_user_review
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;

-- 2) Bảng tạm cho dữ liệu đến muộn, cấu trúc giống hệt raw (cùng cột, engine, PARTITION BY, ORDER BY).
--    Tạo SAU khi raw đã có processed_at để bảng tạm cũng có cột này.
CREATE TABLE IF NOT EXISTS late_raw_product_snapshot AS raw_product_snapshot;
CREATE TABLE IF NOT EXISTS late_raw_user_review AS raw_user_review;
-- (bảng tạm tạo từ trước khi có processed_at thì thêm cột cho khớp với raw)
ALTER TABLE late_raw_product_snapshot
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
ALTER TABLE late_raw_user_review
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;

-- 3) Bảng stage của loader bronze theo ngày (b_bronze/sql/daily). Loader tự tạo nếu chưa có ;
--    tạo sẵn ở đây để run_late_data.sh đọc được ngay cả khi loader ngày chưa chạy lần nào.
CREATE TABLE IF NOT EXISTS bronze_product_snapshot__day_stage AS raw_product_snapshot;
CREATE TABLE IF NOT EXISTS bronze_user_review__day_stage AS raw_user_review;

-- 4) Log phát hiện / xử lý dữ liệu đến muộn. Bảng late_raw_* bị TRUNCATE sau mỗi lần xử lý,
--    nên lịch sử "ngày nào có bao nhiêu dòng muộn, của ngày quan sát nào" nằm ở đây.
--    1 dòng = 1 (bảng raw, ngày ingest, ngày quan sát) trong 1 lần xử lý.
--    Ngày quan sát trong log = ngày mà silver / gold / mart cần dựng lại để có dữ liệu muộn.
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
