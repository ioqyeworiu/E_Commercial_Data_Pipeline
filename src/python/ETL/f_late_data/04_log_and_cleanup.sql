-- =====================================================================================
-- f_late_data / 04: kiểm tra đã xử lý xong, ghi late_data_log, rồi TRUNCATE bảng tạm late_raw_*.
--
-- "Xử lý xong" = (a) mọi key trong bảng tạm đã có trong bronze
--              + (b) không còn dòng raw nào của các key đó (partition run_date) mà processed_at IS NULL.
-- Một trong hai kiểm tra không đạt -> throwIf dừng file: KHÔNG ghi log, KHÔNG TRUNCATE.
-- Bảng tạm giữ nguyên để chạy lại 02 -> 04 (hoặc cả ngày đó) sau khi sửa lỗi.
-- Bảng tạm chỉ bị TRUNCATE, không DROP: nó nằm chờ đợt dữ liệu muộn tiếp theo.
--
-- Tham số: run_date (Date), processed_at (DateTime, giờ Việt Nam; cùng giá trị đã dùng ở 02, 03)
-- =====================================================================================

-- ---------------------------------------------------------------- kiểm tra
SELECT throwIf(count() > 0,
    'late_raw_product_snapshot: có key chưa vào bronze, giữ bảng tạm để chạy lại')
FROM (SELECT DISTINCT lowerUTF8(idempotency_key) AS k FROM late_raw_product_snapshot)
WHERE k NOT IN (
    SELECT idempotency_key
    FROM bronze_product_snapshot
    WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_product_snapshot)
      AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM late_raw_product_snapshot)
)
FORMAT Null;

SELECT throwIf(count() > 0,
    'late_raw_user_review: có key chưa vào bronze, giữ bảng tạm để chạy lại')
FROM (SELECT DISTINCT lowerUTF8(idempotency_key) AS k FROM late_raw_user_review)
WHERE k NOT IN (
    SELECT idempotency_key
    FROM bronze_user_review
    WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_user_review)
      AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM late_raw_user_review)
)
FORMAT Null;

SELECT throwIf(count() > 0,
    'raw_product_snapshot: còn dòng muộn chưa gán processed_at, giữ bảng tạm để chạy lại')
FROM raw_product_snapshot
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND bronze_is_late(observed_at, ingested_at)
  AND idempotency_key IN (SELECT idempotency_key FROM late_raw_product_snapshot)
FORMAT Null;

SELECT throwIf(count() > 0,
    'raw_user_review: còn dòng muộn chưa gán processed_at, giữ bảng tạm để chạy lại')
FROM raw_user_review
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND bronze_is_late(observed_at, ingested_at)
  AND idempotency_key IN (SELECT idempotency_key FROM late_raw_user_review)
FORMAT Null;


-- ---------------------------------------------------------------- ghi log (1 dòng / bảng / ngày quan sát)
-- inserted_keys: key có trong bronze với ingested_at = processed_at của lần này (02 vừa ghi).
-- already_in_bronze: phần còn lại, tức key đã có trong bronze từ trước.
INSERT INTO late_data_log (
    table_name, ingest_date, observed_date, late_days, late_rows, late_keys,
    inserted_keys, already_in_bronze, min_late_seconds, max_late_seconds, processed_at
)
SELECT
    'raw_product_snapshot',
    ingest_date,
    observed_date,
    dateDiff('day', observed_date, ingest_date),
    count(),
    uniqExact(k) AS n_keys,
    uniqExactIf(k, k IN (
        SELECT idempotency_key
        FROM bronze_product_snapshot
        WHERE ingested_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
          AND url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_product_snapshot)
    )) AS n_inserted,
    n_keys - n_inserted,
    min(late_s),
    max(late_s),
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}
FROM (
    SELECT lowerUTF8(idempotency_key) AS k,
           toDate(ingested_at) AS ingest_date,
           assumeNotNull(bronze_observed_date(observed_at)) AS observed_date,
           assumeNotNull(dateDiff('second', parseDateTimeBestEffortOrNull(observed_at, 'UTC'), ingested_at)) AS late_s
    FROM late_raw_product_snapshot
)
GROUP BY ingest_date, observed_date;

INSERT INTO late_data_log (
    table_name, ingest_date, observed_date, late_days, late_rows, late_keys,
    inserted_keys, already_in_bronze, min_late_seconds, max_late_seconds, processed_at
)
SELECT
    'raw_user_review',
    ingest_date,
    observed_date,
    dateDiff('day', observed_date, ingest_date),
    count(),
    uniqExact(k) AS n_keys,
    uniqExactIf(k, k IN (
        SELECT idempotency_key
        FROM bronze_user_review
        WHERE ingested_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
          AND url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_user_review)
    )) AS n_inserted,
    n_keys - n_inserted,
    min(late_s),
    max(late_s),
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}
FROM (
    SELECT lowerUTF8(idempotency_key) AS k,
           toDate(ingested_at) AS ingest_date,
           assumeNotNull(bronze_observed_date(observed_at)) AS observed_date,
           assumeNotNull(dateDiff('second', parseDateTimeBestEffortOrNull(observed_at, 'UTC'), ingested_at)) AS late_s
    FROM late_raw_user_review
)
GROUP BY ingest_date, observed_date;

SELECT
    table_name, ingest_date, observed_date, late_days, late_rows, late_keys, inserted_keys, already_in_bronze,
    formatReadableTimeDelta(min_late_seconds) AS min_late,
    formatReadableTimeDelta(max_late_seconds) AS max_late,
    processed_at
FROM late_data_log
WHERE processed_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
  AND ingest_date = {run_date:Date}
ORDER BY table_name, observed_date
FORMAT PrettyCompactMonoBlock;


-- ---------------------------------------------------------------- dọn bảng tạm
TRUNCATE TABLE late_raw_product_snapshot;
TRUNCATE TABLE late_raw_user_review;
