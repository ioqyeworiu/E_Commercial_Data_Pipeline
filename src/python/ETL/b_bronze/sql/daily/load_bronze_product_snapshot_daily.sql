-- raw sang bronze theo ngày, luồng đúng hạn (run_date, processed_at)

-- 0) ---------------------------------------------------------------------------------
ALTER TABLE raw_product_snapshot
    ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
-- cho phép lightweight UPDATE ở bước 3 (chạy lại không sao)
ALTER TABLE raw_product_snapshot
    MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE IF NOT EXISTS bronze_product_snapshot__day_stage AS raw_product_snapshot;

-- Stage chỉ được chứa dòng của run_date
SELECT throwIf(count() > 0,
    'bronze_product_snapshot__day_stage còn dòng của ngày ingest khác: chạy lại ngày đó trước')
FROM bronze_product_snapshot__day_stage
WHERE toDate(ingested_at) != {run_date:Date}
FORMAT Null;


-- 1) ---------------------------------------------------------------------------------
INSERT INTO bronze_product_snapshot__day_stage (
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
  AND NOT bronze_is_late(observed_at, ingested_at)
  AND idempotency_key NOT IN (SELECT idempotency_key FROM bronze_product_snapshot__day_stage);


-- 2) stage sang bronze, bỏ key đã có trong bronze
INSERT INTO bronze_product_snapshot (
    idempotency_key,
    url_id,
    title,
    brand,
    brand_normalized,
    price,
    discount,
    sell_price,
    sold,
    product_rate,
    product_rate_cnt,
    category_tree,
    brand_origin,
    made_in,
    warranty,
    description,
    seller,
    seller_rate,
    seller_rate_cnt,
    additional_info,
    observed_at,
    ingested_at
)
SELECT
    lowerUTF8(r.idempotency_key),
    ifNull(toInt32OrNull(lowerUTF8(r.url_id)), 0),
    ifNull(bronze_normalize_title(r.title), ''),
    trimBoth(r.brand),
    bronze_normalize_brand(r.brand),
    ifNull(bronze_normalize_price(r.price), 0),
    bronze_normalize_discount(r.discount),
    ifNull(bronze_normalize_price(r.sell_price), 0),
    bronze_normalize_sold(r.sold),
    bronze_normalize_rating(r.product_rate),
    bronze_normalize_rating_count(r.product_rate_cnt),
    lowerUTF8(r.category_tree),
    lowerUTF8(r.brand_origin),
    lowerUTF8(r.made_in),
    bronze_normalize_warranty(r.warranty),
    lowerUTF8(r.description),
    lowerUTF8(r.seller),
    bronze_normalize_rating(r.seller_rate),
    bronze_normalize_rating_count(r.seller_rate_cnt),
    lowerUTF8(r.additional_info),
    ifNull(parseDateTimeBestEffortOrNull(r.observed_at, 'UTC'), toDateTime(0, 'UTC')),
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}                    -- = raw.processed_at ở bước 3
FROM (
    SELECT
        idempotency_key, url_id, observed_at, title, brand, price, discount, sell_price, sold,
        product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty,
        description, seller, seller_rate, seller_rate_cnt, additional_info
    FROM bronze_product_snapshot__day_stage
    WHERE lowerUTF8(idempotency_key) NOT IN (
        SELECT idempotency_key
        FROM bronze_product_snapshot
        WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_product_snapshot__day_stage)
          AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM bronze_product_snapshot__day_stage)
    )
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;


-- 3) Lightweight UPDATE gán processed_at (nhanh hơn mutation)
UPDATE raw_product_snapshot
    SET processed_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
    WHERE toDate(ingested_at) = {run_date:Date}
      AND processed_at IS NULL
      AND NOT bronze_is_late(observed_at, ingested_at)
      AND idempotency_key IN (SELECT idempotency_key FROM bronze_product_snapshot__day_stage);


-- 4) a) mọi key trong stage đã có trong bronze
SELECT throwIf(count() > 0,
    'bronze_product_snapshot__day_stage: có key chưa vào bronze, giữ stage để chạy lại')
FROM (SELECT DISTINCT lowerUTF8(idempotency_key) AS k FROM bronze_product_snapshot__day_stage)
WHERE k NOT IN (
    SELECT idempotency_key
    FROM bronze_product_snapshot
    WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_product_snapshot__day_stage)
      AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM bronze_product_snapshot__day_stage)
)
FORMAT Null;

-- b) không còn dòng raw nào của stage mà processed_at IS NULL
SELECT throwIf(count() > 0,
    'raw_product_snapshot: còn dòng của stage chưa gán processed_at, giữ stage để chạy lại')
FROM raw_product_snapshot
WHERE toDate(ingested_at) = {run_date:Date}
  AND processed_at IS NULL
  AND NOT bronze_is_late(observed_at, ingested_at)
  AND idempotency_key IN (SELECT idempotency_key FROM bronze_product_snapshot__day_stage)
FORMAT Null;

-- Tóm tắt lần chạy
SELECT
    'raw_product_snapshot' AS table_name,
    {run_date:Date} AS ingest_date,
    count() AS staged_rows,
    uniqExact(lowerUTF8(idempotency_key)) AS staged_keys,
    uniqExactIf(lowerUTF8(idempotency_key), lowerUTF8(idempotency_key) IN (
        SELECT idempotency_key
        FROM bronze_product_snapshot
        WHERE ingested_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
          AND url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM bronze_product_snapshot__day_stage)
    )) AS inserted_keys,
    staged_keys - inserted_keys AS already_in_bronze,
    {processed_at:DateTime('Asia/Ho_Chi_Minh')} AS run_processed_at
FROM bronze_product_snapshot__day_stage
FORMAT PrettyCompactMonoBlock;

TRUNCATE TABLE bronze_product_snapshot__day_stage;
