-- =====================================================================================
-- TEST: chèn dữ liệu đến muộn 1–3 ngày vào raw, lấy từ các dòng của bộ dữ liệu test (url_id >= 1.000.000).
-- Bộ sinh test_data chỉ tạo dòng muộn vài phút (crawl sát nửa đêm, ClickHouse nhận sau 0h),
-- nên file này thêm dòng muộn nhiều ngày để kiểm tra f_late_data. CHẠY 1 LẦN, sau generate.
-- cleanup_test_data.sql xóa được các dòng này (cùng điều kiện url_id >= 1.000.000).
--
-- raw_product_snapshot, khoảng 2.000 dòng (1/5.000 số dòng test), chia 4 loại theo hash của key:
--   kind 0: Kafka gửi lại muộn. Giữ nguyên dòng (cùng idempotency_key), chỉ đổi ingested_at sang 1–3 ngày sau.
--           Key đã có trong bronze -> f_late_data không ghi thêm, chỉ gán processed_at (already_in_bronze).
--   kind 1..3: dòng MỚI muộn kind ngày (lần crawl khác, observed_at lệch 30 giây) -> idempotency_key mới
--           -> f_late_data phải ghi vào bronze (inserted_keys).
-- raw_user_review, khoảng 260 dòng: chỉ kiểu Kafka gửi lại muộn 1–3 ngày (khóa review là nội dung review).
-- ingested_at = 0h ngày (ngày quan sát + số ngày muộn) + một số giây ngẫu nhiên trong ngày.
--
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> -d ecommercial_warehouse \
--       --multiquery < src/python/ETL/f_late_data/test/inject_late_rows.sql
-- rồi: bash src/python/ETL/f_late_data/run_late_data.sh backfill
-- =====================================================================================

INSERT INTO raw_product_snapshot (
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, observed_at, ingested_at, idempotency_key
)
SELECT
    url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
    category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
    additional_info, new_observed_at, new_ingested_at,
    -- giống load_raw_product_snapshot.py: sha2(concat_ws('\u0001', url_id, observed_at), 256)
    if(kind = 0, idempotency_key, lower(hex(SHA256(concat(url_id, '\x01', new_observed_at)))))
FROM (
    SELECT
        url_id, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt,
        category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt,
        additional_info, observed_at, idempotency_key,
        cityHash64(idempotency_key, 'late_kind') % 4 AS kind,
        if(kind = 0, 1 + cityHash64(idempotency_key, 'late_days') % 3, kind) AS inj_late_days,
        -- '2026-10-08T03:12:45.123456+07:00': ký tự 18..19 là giây. Dòng mới = 1 lần crawl khác, lệch 30 giây
        -- trong cùng phút: (giây + 30) % 60. Không bao giờ qua nửa đêm nên ngày quan sát giữ nguyên.
        -- Phải lệch ít nhất 1 giây: bronze lưu observed_at dạng DateTime (theo giây). Bản cũ chỉ +1 micro giây
        -- nên mỗi dòng mới trùng (url_id, observed_at) với dòng gốc; silver chỉ có hạng rank() = 1, nên ra
        -- 2 dòng bằng nhau (xem LATE_DATA.md, mục 8).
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
