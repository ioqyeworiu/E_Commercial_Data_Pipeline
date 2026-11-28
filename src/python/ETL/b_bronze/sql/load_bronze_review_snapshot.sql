-- =====================================================================================
-- raw_user_review -> bronze_user_review bằng SQL thuần ClickHouse.
-- Bản tương đương của job Spark load_bronze_review_snapshot.py:
--   * cùng các hàm chuẩn hoá (bronze_udf.sql = preprocessing_func/review_snapshot_norm.py),
--   * cùng cách loại trùng: dropDuplicates(["idempotency_key"]) trên key đã lower(), giữ 1 dòng bất kỳ,
--   * cùng kiểu dữ liệu đích và cùng cách lưu NULL (cột không Nullable nhận '' / 0),
--   * cùng chế độ APPEND: chạy lại mà không TRUNCATE bronze_user_review sẽ nhân đôi dữ liệu.
-- Khác Spark: loại trùng TRƯỚC khi chuẩn hoá (LIMIT 1 BY) nên không chuẩn hoá thừa các bản trùng.
-- Kết quả không đổi vì các bản trùng giống hệt nhau (cùng 1 message Kafka gửi lại).
--
-- Cần chạy bronze_udf.sql trước. Chạy từ gốc repo:
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery < src/python/ETL/b_bronze/sql/load_bronze_review_snapshot.sql
-- Số đo hiệu năng: ../BRONZE_SQL_PERFORMANCE.md
-- =====================================================================================

INSERT INTO bronze_user_review (
    idempotency_key,
    url_id,
    user_name,
    joined_duration,
    reviewed,
    thank_received,
    star_score,
    status,
    comment,
    images_urls,
    rated_at,
    use_time,
    prod_properties,
    observed_at,
    ingested_at
)
SELECT
    lowerUTF8(r.idempotency_key),
    ifNull(toInt32OrNull(lowerUTF8(r.url_id)), 0),                 -- Spark: lower().cast('int')
    lowerUTF8(r.user_name),
    -- Spark: to_hours(...).cast('float'), cột đích là int -> giữ phần nguyên
    ifNull(bronze_double_to_int32(toFloat32(bronze_to_hours(r.joined_duration))), 0),
    bronze_parse_count(r.reviewed),
    bronze_parse_count(r.thank_received),
    toFloat32(bronze_parse_star_score(r.star_score)),
    lowerUTF8(r.status),
    bronze_clean_comment(r.comment),
    lowerUTF8(r.images_urls),
    ifNull(toFloat32(bronze_to_hours(r.rated_at)), 0),             -- đơn vị: giờ
    ifNull(toFloat32(bronze_to_hours(r.use_time)), 0),             -- đơn vị: giờ
    ifNull(bronze_clean_prod_properties(r.prod_properties), ''),
    -- cắt phần lẻ giây ; chuỗi không có offset hiểu là UTC như Spark (session timeZone = Etc/UTC)
    ifNull(parseDateTimeBestEffortOrNull(r.observed_at, 'UTC'), toDateTime(0, 'UTC')),
    now('Asia/Ho_Chi_Minh')                                        -- Spark: current_timestamp()
FROM (
    SELECT
        idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
        status, comment, images_urls, rated_at, use_time, prod_properties, observed_at
    FROM raw_user_review
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;
