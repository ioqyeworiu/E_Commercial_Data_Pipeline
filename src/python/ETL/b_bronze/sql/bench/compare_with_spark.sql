-- So bảng do loader SQL tạo (bronze_*__sqlbench) với bảng do job Spark tạo (bronze_*), không cần JOIN:
-- với mỗi cột, sum(cityHash64(idempotency_key, cột)) của 2 bảng phải bằng nhau.
-- content_hash giống docs/disk_usage/fingerprint.sql (Spark ngày 14-15/11: 9980225000634678051).
-- Mọi cột trừ ingested_at (thời điểm chạy).

WITH
    ['rows', 'keys', 'url_id', 'title', 'brand', 'brand_normalized', 'price', 'discount', 'sell_price', 'sold',
     'product_rate', 'product_rate_cnt', 'category_tree', 'brand_origin', 'made_in', 'warranty', 'description',
     'seller', 'seller_rate', 'seller_rate_cnt', 'additional_info', 'observed_at', 'content_hash'] AS names,
    (SELECT [count(), uniqExact(idempotency_key),
             sum(cityHash64(idempotency_key, url_id)), sum(cityHash64(idempotency_key, title)),
             sum(cityHash64(idempotency_key, brand)), sum(cityHash64(idempotency_key, ifNull(brand_normalized, '<NULL>'))),
             sum(cityHash64(idempotency_key, price)), sum(cityHash64(idempotency_key, discount)),
             sum(cityHash64(idempotency_key, sell_price)), sum(cityHash64(idempotency_key, sold)),
             sum(cityHash64(idempotency_key, product_rate)), sum(cityHash64(idempotency_key, product_rate_cnt)),
             sum(cityHash64(idempotency_key, category_tree)), sum(cityHash64(idempotency_key, brand_origin)),
             sum(cityHash64(idempotency_key, made_in)), sum(cityHash64(idempotency_key, warranty)),
             sum(cityHash64(idempotency_key, description)), sum(cityHash64(idempotency_key, seller)),
             sum(cityHash64(idempotency_key, seller_rate)), sum(cityHash64(idempotency_key, seller_rate_cnt)),
             sum(cityHash64(idempotency_key, additional_info)), sum(cityHash64(idempotency_key, observed_at)),
             sum(cityHash64(idempotency_key, url_id, title, brand, ifNull(brand_normalized, '<NULL>'), price, discount,
                 sell_price, sold, product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty,
                 description, seller, seller_rate, seller_rate_cnt, additional_info, observed_at))]
     FROM bronze_product_snapshot__sqlbench) AS sql_v,
    (SELECT [count(), uniqExact(idempotency_key),
             sum(cityHash64(idempotency_key, url_id)), sum(cityHash64(idempotency_key, title)),
             sum(cityHash64(idempotency_key, brand)), sum(cityHash64(idempotency_key, ifNull(brand_normalized, '<NULL>'))),
             sum(cityHash64(idempotency_key, price)), sum(cityHash64(idempotency_key, discount)),
             sum(cityHash64(idempotency_key, sell_price)), sum(cityHash64(idempotency_key, sold)),
             sum(cityHash64(idempotency_key, product_rate)), sum(cityHash64(idempotency_key, product_rate_cnt)),
             sum(cityHash64(idempotency_key, category_tree)), sum(cityHash64(idempotency_key, brand_origin)),
             sum(cityHash64(idempotency_key, made_in)), sum(cityHash64(idempotency_key, warranty)),
             sum(cityHash64(idempotency_key, description)), sum(cityHash64(idempotency_key, seller)),
             sum(cityHash64(idempotency_key, seller_rate)), sum(cityHash64(idempotency_key, seller_rate_cnt)),
             sum(cityHash64(idempotency_key, additional_info)), sum(cityHash64(idempotency_key, observed_at)),
             sum(cityHash64(idempotency_key, url_id, title, brand, ifNull(brand_normalized, '<NULL>'), price, discount,
                 sell_price, sold, product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty,
                 description, seller, seller_rate, seller_rate_cnt, additional_info, observed_at))]
     FROM bronze_product_snapshot) AS spark_v
SELECT 'bronze_product_snapshot' AS tbl, t.1 AS metric, t.2 AS sql_value, t.3 AS spark_value,
       if(t.2 = t.3, 'OK', 'DIFF') AS result
FROM (SELECT arrayJoin(arrayZip(names, sql_v, spark_v)) AS t)
FORMAT PrettyCompactMonoBlock;

WITH
    ['rows', 'keys', 'url_id', 'user_name', 'joined_duration', 'reviewed', 'thank_received', 'star_score', 'comment',
     'status', 'images_urls', 'rated_at', 'use_time', 'prod_properties', 'observed_at', 'content_hash'] AS names,
    (SELECT [count(), uniqExact(idempotency_key),
             sum(cityHash64(idempotency_key, url_id)), sum(cityHash64(idempotency_key, user_name)),
             sum(cityHash64(idempotency_key, joined_duration)), sum(cityHash64(idempotency_key, reviewed)),
             sum(cityHash64(idempotency_key, thank_received)), sum(cityHash64(idempotency_key, star_score)),
             sum(cityHash64(idempotency_key, comment)), sum(cityHash64(idempotency_key, status)),
             sum(cityHash64(idempotency_key, images_urls)), sum(cityHash64(idempotency_key, rated_at)),
             sum(cityHash64(idempotency_key, use_time)), sum(cityHash64(idempotency_key, prod_properties)),
             sum(cityHash64(idempotency_key, observed_at)),
             sum(cityHash64(idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
                 comment, status, images_urls, rated_at, use_time, prod_properties, observed_at))]
     FROM bronze_user_review__sqlbench) AS sql_v,
    (SELECT [count(), uniqExact(idempotency_key),
             sum(cityHash64(idempotency_key, url_id)), sum(cityHash64(idempotency_key, user_name)),
             sum(cityHash64(idempotency_key, joined_duration)), sum(cityHash64(idempotency_key, reviewed)),
             sum(cityHash64(idempotency_key, thank_received)), sum(cityHash64(idempotency_key, star_score)),
             sum(cityHash64(idempotency_key, comment)), sum(cityHash64(idempotency_key, status)),
             sum(cityHash64(idempotency_key, images_urls)), sum(cityHash64(idempotency_key, rated_at)),
             sum(cityHash64(idempotency_key, use_time)), sum(cityHash64(idempotency_key, prod_properties)),
             sum(cityHash64(idempotency_key, observed_at)),
             sum(cityHash64(idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
                 comment, status, images_urls, rated_at, use_time, prod_properties, observed_at))]
     FROM bronze_user_review) AS spark_v
SELECT 'bronze_user_review' AS tbl, t.1 AS metric, t.2 AS sql_value, t.3 AS spark_value,
       if(t.2 = t.3, 'OK', 'DIFF') AS result
FROM (SELECT arrayJoin(arrayZip(names, sql_v, spark_v)) AS t)
FORMAT PrettyCompactMonoBlock;
