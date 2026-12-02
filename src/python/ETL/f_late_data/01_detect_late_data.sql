-- =====================================================================================
-- f_late_data / 01: PHÁT HIỆN dữ liệu đến muộn của 1 ngày ingest và chép vào bảng tạm late_raw_*.
--
-- Dòng đến muộn: toDate(ingested_at) > ngày quan sát (bronze_is_late, xem b_bronze/sql/bronze_udf.sql).
-- Ngày D = run_date là ngày ingest, nên mỗi lần chỉ quét đúng 1 partition của raw (PARTITION BY toDate(ingested_at)).
-- Chỉ lấy dòng processed_at IS NULL (chưa vào bronze). Key đã có trong bảng tạm thì bỏ qua -> chạy lại an toàn.
--
-- Tham số: run_date (Date)
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> -d ecommercial_warehouse \
--       --param_run_date=2026-11-01 --multiquery < src/python/ETL/f_late_data/01_detect_late_data.sql
-- Thường chạy qua: bash src/python/ETL/f_late_data/run_late_data.sh late 2026-11-01
-- =====================================================================================

-- Bảng tạm chỉ chứa dữ liệu muộn của 1 ngày ingest. Còn dòng ngày khác nghĩa là lần xử lý ngày đó
-- bị lỗi giữa chừng (04 chưa TRUNCATE): xử lý xong ngày đó trước.
SELECT throwIf(count() > 0,
    'late_raw_product_snapshot còn dòng của ngày ingest khác: chạy late cho ngày đó trước')
FROM late_raw_product_snapshot
WHERE toDate(ingested_at) != {run_date:Date}
FORMAT Null;

SELECT throwIf(count() > 0,
    'late_raw_user_review còn dòng của ngày ingest khác: chạy late cho ngày đó trước')
FROM late_raw_user_review
WHERE toDate(ingested_at) != {run_date:Date}
FORMAT Null;


INSERT INTO late_raw_product_snapshot (
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, observed_at, ingested_at, processed_at, idempotency_key
)
SELECT
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, observed_at, ingested_at, processed_at, idempotency_key
FROM raw_product_snapshot
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND bronze_is_late(observed_at, ingested_at)
  AND idempotency_key NOT IN (SELECT idempotency_key FROM late_raw_product_snapshot);


INSERT INTO late_raw_user_review (
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at, ingested_at, processed_at, idempotency_key
)
SELECT
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at, ingested_at, processed_at, idempotency_key
FROM raw_user_review
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND bronze_is_late(observed_at, ingested_at)
  AND idempotency_key NOT IN (SELECT idempotency_key FROM late_raw_user_review);


-- Kết quả phát hiện của ngày ingest run_date, chia theo ngày quan sát (không có dòng muộn thì không in gì).
SELECT
    table_name,
    ingest_date,
    observed_date,
    dateDiff('day', observed_date, ingest_date) AS late_days,
    count() AS late_rows,
    uniqExact(idempotency_key) AS late_keys,
    formatReadableTimeDelta(min(late_s)) AS min_late,
    formatReadableTimeDelta(max(late_s)) AS max_late
FROM (
    SELECT 'raw_product_snapshot' AS table_name, idempotency_key, toDate(ingested_at) AS ingest_date,
           assumeNotNull(bronze_observed_date(observed_at)) AS observed_date,
           assumeNotNull(dateDiff('second', parseDateTimeBestEffortOrNull(observed_at, 'UTC'), ingested_at)) AS late_s
    FROM late_raw_product_snapshot
    UNION ALL
    SELECT 'raw_user_review', idempotency_key, toDate(ingested_at),
           assumeNotNull(bronze_observed_date(observed_at)),
           assumeNotNull(dateDiff('second', parseDateTimeBestEffortOrNull(observed_at, 'UTC'), ingested_at))
    FROM late_raw_user_review
)
GROUP BY table_name, ingest_date, observed_date
ORDER BY table_name, observed_date
FORMAT PrettyCompactMonoBlock;
