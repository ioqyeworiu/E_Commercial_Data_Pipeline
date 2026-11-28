-- =====================================================================================
-- raw_product_snapshot -> bronze_product_snapshot bằng SQL thuần ClickHouse.
-- Bản tương đương của job Spark load_bronze_product_snapshot.py:
--   * cùng cách loại trùng theo idempotency_key (RAW_DEDUP_QUERY: chỉ GROUP BY các key bị trùng),
--   * cùng các hàm chuẩn hoá (bronze_udf.sql = preprocessing_func/product_snapshot_norm.py),
--   * cùng kiểu dữ liệu đích và cùng cách lưu NULL (cột không Nullable nhận '' / 0),
--   * cùng chế độ APPEND: chạy lại mà không TRUNCATE bronze_product_snapshot sẽ nhân đôi dữ liệu.
-- Khác Spark: dữ liệu không rời ClickHouse (không JDBC), 1 câu INSERT ... SELECT thay cho
-- 10.000 lệnh INSERT 1.000 dòng.
--
-- Cần chạy bronze_udf.sql trước. Chạy từ gốc repo:
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery < src/python/ETL/b_bronze/sql/load_bronze_product_snapshot.sql
-- Số đo hiệu năng: ../BRONZE_SQL_PERFORMANCE.md
-- =====================================================================================

-- B1. Tập hash 64-bit của các idempotency_key xuất hiện > 1 lần (khoảng 50k / 10 triệu).
-- Tính 1 lần vào bảng Set. Job Spark nhúng subquery này 2 lần nên ClickHouse quét key 2 lần.
-- GROUP BY trên UInt64 chỉ tốn khoảng 1/3 bộ nhớ so với GROUP BY trên chuỗi hex 64 ký tự.
DROP TABLE IF EXISTS bronze_product_snapshot__dup_hash;
CREATE TABLE bronze_product_snapshot__dup_hash ENGINE = Set AS
SELECT cityHash64(idempotency_key) AS h
FROM raw_product_snapshot
GROUP BY h
HAVING count() > 1;

-- B2. Loại trùng + chuẩn hoá + ghi trong 1 câu.
--   nhánh 1: hash xuất hiện đúng 1 lần -> key chắc chắn duy nhất -> đi thẳng, không gom nhóm.
--   nhánh 2: hash bị trùng -> GROUP BY theo key THẬT, giữ 1 dòng bất kỳ (any). Hai key khác nhau mà
--            trùng hash vẫn ra 2 dòng riêng, nên kết quả đúng tuyệt đối, không phụ thuộc hash.
-- Ngữ nghĩa giống dropDuplicates(["idempotency_key"]): các bản trùng là cùng 1 message Kafka gửi lại.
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
    -- '2026-10-07T23:54:06.972076+07:00' -> 2026-10-07 23:54:06 (cắt phần lẻ giây, như Spark -> JDBC -> DateTime).
    -- Chuỗi KHÔNG có offset được hiểu là giờ UTC, giống Spark (spark.sql.session.timeZone = múi giờ JVM = Etc/UTC
    -- trong container). Crawler luôn gửi kèm offset (+07:00) nên thực tế không ảnh hưởng.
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
