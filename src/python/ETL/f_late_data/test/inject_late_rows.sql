-- TEST: chèn dữ liệu muộn 1-3 ngày vào raw, chạy 1 lần sau generate

INSERT INTO raw_product_snapshot (
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, observed_at, ingested_at, idempotency_key
)
SELECT
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, new_observed_at, new_ingested_at,
    -- Giống idempotency_key của load_raw_product_snapshot.py
    if(kind = 0, idempotency_key, lower(hex(SHA256(concat(url_id, '\x01', new_observed_at)))))
FROM (
    SELECT
        url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
        category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
        additional_info, observed_at, idempotency_key,
        cityHash64(idempotency_key, 'late_kind') % 4 AS kind,
        if(kind = 0, 1 + cityHash64(idempotency_key, 'late_days') % 3, kind) AS inj_late_days,
        -- Dòng mới lệch 30 giây trong cùng phút, ngày quan sát giữ nguyên
        if(kind = 0, observed_at,
           concat(substring(observed_at, 1, 17),
                  leftPad(toString((toUInt8OrZero(substring(observed_at, 18, 2)) + 30) % 60), 2, '0'),
                  substring(observed_at, 20))) AS new_observed_at,
        toDateTime(assumeNotNull(bronze_observed_date(observed_at)) + inj_late_days, 'Asia/Ho_Chi_Minh')
            + toIntervalSecond(cityHash64(idempotency_key, 'late_sec') % 86400) AS new_ingested_at
    FROM raw_product_snapshot
    WHERE toInt64OrZero(url_id) >= 1000000
      AND cityHash64(idempotency_key, 'inject_late') % 5000 = 0
      AND bronze_observed_date(observed_at) IS NOT NULL
      AND NOT bronze_is_late(observed_at, ingested_at)        -- chỉ lấy dòng gốc đúng hạn (không lấy lại dòng đã chèn)
);

INSERT INTO raw_user_review (
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at, ingested_at, idempotency_key
)
SELECT
    url_id, user_name, joined_duration, reviewed, thank_received, star_score, comment, status,
    images_urls, rated_at, use_time, prod_properties, observed_at,
    toDateTime(assumeNotNull(bronze_observed_date(observed_at)) + 1 + cityHash64(idempotency_key, observed_at, 'late_days') % 3,
               'Asia/Ho_Chi_Minh')
        + toIntervalSecond(cityHash64(idempotency_key, observed_at, 'late_sec') % 86400),
    idempotency_key
FROM raw_user_review
WHERE toInt64OrZero(url_id) >= 1000000
  AND cityHash64(idempotency_key, observed_at, 'inject_late') % 2000 = 0
  AND bronze_observed_date(observed_at) IS NOT NULL
  AND NOT bronze_is_late(observed_at, ingested_at);

-- Dòng muộn đang chờ xử lý theo ngày ingest và số ngày muộn
SELECT table_name, ingest_date, late_days, count() AS pending_late_rows
FROM (
    SELECT 'raw_product_snapshot' AS table_name, toDate(ingested_at) AS ingest_date,
           dateDiff('day', assumeNotNull(bronze_observed_date(observed_at)), toDate(ingested_at)) AS late_days
    FROM raw_product_snapshot
    WHERE processed_at IS NULL AND bronze_is_late(observed_at, ingested_at)
    UNION ALL
    SELECT 'raw_user_review', toDate(ingested_at),
           dateDiff('day', assumeNotNull(bronze_observed_date(observed_at)), toDate(ingested_at))
    FROM raw_user_review
    WHERE processed_at IS NULL AND bronze_is_late(observed_at, ingested_at)
)
GROUP BY table_name, ingest_date, late_days
ORDER BY table_name, ingest_date, late_days
FORMAT PrettyCompactMonoBlock;
