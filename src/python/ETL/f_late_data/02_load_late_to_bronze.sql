-- 02: nạp dữ liệu muộn từ late_raw_* vào bronze (tham số processed_at)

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
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}
FROM (
    SELECT
        idempotency_key, url_id, observed_at, title, brand, price, discount, sell_price, sold,
        product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty,
        description, seller, seller_rate, seller_rate_cnt, additional_info
    FROM late_raw_product_snapshot
    WHERE lowerUTF8(idempotency_key) NOT IN (
        SELECT idempotency_key
        FROM bronze_product_snapshot
        WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_product_snapshot)
          AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM late_raw_product_snapshot)
    )
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;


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
    {processed_at:DateTime('Asia/Ho_Chi_Minh')}
FROM (
    SELECT
        idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
        status, comment, images_urls, rated_at, use_time, prod_properties, observed_at
    FROM late_raw_user_review
    WHERE lowerUTF8(idempotency_key) NOT IN (
        SELECT idempotency_key
        FROM bronze_user_review
        WHERE url_id IN (SELECT ifNull(toInt32OrNull(lowerUTF8(url_id)), 0) FROM late_raw_user_review)
          AND idempotency_key IN (SELECT lowerUTF8(idempotency_key) FROM late_raw_user_review)
    )
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;
