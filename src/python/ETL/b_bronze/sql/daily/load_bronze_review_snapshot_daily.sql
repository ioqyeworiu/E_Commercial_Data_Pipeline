-- raw_user_review sang bronze theo ngày, như bản product_snapshot_daily

-- 0) ---------------------------------------------------------------------------------
ALTER TABLE raw_user_review
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
-- cho phép lightweight UPDATE ở bước 3 (chạy lại không sao)
ALTER TABLE raw_user_review
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE IF NOT EXISTS bronze_user_review__day_stage AS raw_user_review;

SELECT throwIf(count() > 0,
    'bronze_user_review__day_stage còn dòng của ngày ingest khác: chạy lại ngày đó trước')
FROM bronze_user_review__day_stage
WHERE toDate(ingested_at) != {run_date:Date}
FORMAT Null;


-- 1) ---------------------------------------------------------------------------------
INSERT INTO bronze_user_review__day_stage (
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at, ingested_at, processed_at, idempotency_key
)
SELECT
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at, ingested_at, processed_at, idempotency_key
FROM raw_user_review
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND NOT bronze_is_late(observed_at, ingested_at)
  AND idempotency_key NOT IN (SELECT idempotency_key FROM bronze_user_review__day_stage);


-- 2) stage sang bronze, ánh xạ cột chép từ load_bronze_review_snapshot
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
    ifNull(toInt32OrNull(lowerUTF8(r.url_id)), 0),
    lowerUTF8(r.user_name),
    ifNull(bronze_double_to_int32(toFloat32(bronze_to_hours(r.joined_duration))), 0),
    bronze_parse_count(r.reviewed),
    bronze_parse_count(r.thank_received),
    toFloat32(bronze_parse_star_score(r.star_score)),
    lowerUTF8(r.status),
    bronze_clean_comment(r.comment),
    lowerUTF8(r.images_urls),
    ifNull(toFloat32(bronze_to_hours(r.rated_at)), 0),
    ifNull(toFloat32(bronze_to_hours(r.use_time)), 0),
    ifNull(bronze_clean_prod_properties(r.prod_properties), ''),
    ifNull(parseDateTimeBestEffortOrNull(r.observed_at, 'UTC'), toDateTime(0, 'UTC')),
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}                    -- = raw.processed_at ở bước 3
FROM (
    SELECT
        idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
        status, comment, images_urls, rated_at, use_time, prod_properties, observed_at
    FROM bronze_user_review__day_stage
    WHERE lowerUTF8(idempotency_key) NOT IN (
        SELECT idempotency_key
        FROM bronze_user_review
        WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_user_review__day_stage)
          AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM bronze_user_review__day_stage)
    )
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;


-- 3) Lightweight UPDATE gán processed_at (nhanh hơn mutation)
UPDATE raw_user_review
    SET processed_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
    WHERE toDate(ingested_at) = {run_date:Date}
      AND processed_at IS NULL
      AND NOT bronze_is_late(observed_at, ingested_at)
      AND idempotency_key IN (SELECT idempotency_key FROM bronze_user_review__day_stage);


-- 4) ---------------------------------------------------------------------------------
SELECT throwIf(count() > 0,
    'bronze_user_review__day_stage: có key chưa vào bronze, giữ stage để chạy lại')
FROM (SELECT DISTINCT lowerUTF8(idempotency_key) AS k FROM bronze_user_review__day_stage)
WHERE k NOT IN (
    SELECT idempotency_key
    FROM bronze_user_review
    WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_user_review__day_stage)
      AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM bronze_user_review__day_stage)
)
FORMAT Null;

SELECT throwIf(count() > 0,
    'raw_user_review: còn dòng của stage chưa gán processed_at, giữ stage để chạy lại')
FROM raw_user_review
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND NOT bronze_is_late(observed_at, ingested_at)
  AND idempotency_key IN (SELECT idempotency_key FROM bronze_user_review__day_stage)
FORMAT Null;

SELECT
    'raw_user_review' AS table_name,
    {run_date:Date} AS ingest_date,
    count() AS staged_rows,
    uniqExact(lowerUTF8(idempotency_key)) AS staged_keys,
    uniqExactIf(lowerUTF8(idempotency_key), lowerUTF8(idempotency_key) IN (
        SELECT idempotency_key
        FROM bronze_user_review
        WHERE ingested_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
          AND url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_user_review__day_stage)
    )) AS inserted_keys,
    staged_keys - inserted_keys AS already_in_bronze,
    {processed_at:DateTime('Asia/Ho_Chi_Minh')} AS run_processed_at
FROM bronze_user_review__day_stage
FORMAT PrettyCompactMonoBlock;

TRUNCATE TABLE bronze_user_review__day_stage;
