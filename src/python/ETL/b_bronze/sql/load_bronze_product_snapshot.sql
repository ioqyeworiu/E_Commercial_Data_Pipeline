-- raw sang bronze bằng SQL thuần, tương đương job Spark (APPEND)

-- B1. Tập hash 64-bit của các key bị trùng, tính 1 lần vào bảng Set
DROP TABLE IF EXISTS bronze_product_snapshot__dup_hash;
CREATE TABLE bronze_product_snapshot__dup_hash ENGINE = Set AS
SELECT cityHash64(idempotency_key) AS h
FROM raw_product_snapshot
GROUP BY h
HAVING count() > 1;

-- B2. Loại trùng + chuẩn hoá + ghi trong 1 câu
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
    ifNull(toInt32OrNull(lowerUTF8(r.url_id)), 0),                 -- Spark: lower().cast('int')
    ifNull(bronze_normalize_title(r.title), ''),
    trimBoth(r.brand),                                             -- giữ tên gốc
    bronze_normalize_brand(r.brand),                               -- Nullable: NULL khi không có brand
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
    -- Cắt phần lẻ giây. Chuỗi không có offset hiểu là UTC như Spark
    ifNull(parseDateTimeBestEffortOrNull(r.observed_at, 'UTC'), toDateTime(0, 'UTC')),
    now('Asia/Ho_Chi_Minh')                                        -- Spark: current_timestamp(), 1 giá trị cho cả lần chạy
FROM (
    SELECT
        idempotency_key, url_id, observed_at, title, brand, price, discount, sell_price, sold,
        product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty,
        description, seller, seller_rate, seller_rate_cnt, additional_info
    FROM raw_product_snapshot
    WHERE cityHash64(idempotency_key) NOT IN bronze_product_snapshot__dup_hash

    UNION ALL

    SELECT
        idempotency_key, any(url_id), any(observed_at), any(title), any(brand), any(price), any(discount),
        any(sell_price), any(sold), any(product_rate), any(product_rate_cnt), any(category_tree),
        any(brand_origin), any(made_in), any(warranty), any(description), any(seller), any(seller_rate),
        any(seller_rate_cnt), any(additional_info)
    FROM raw_product_snapshot
    WHERE cityHash64(idempotency_key) IN bronze_product_snapshot__dup_hash
    GROUP BY idempotency_key
) AS r;

DROP TABLE bronze_product_snapshot__dup_hash;
