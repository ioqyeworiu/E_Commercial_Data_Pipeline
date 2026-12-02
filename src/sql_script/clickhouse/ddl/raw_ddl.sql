CREATE TABLE raw_product_snapshot(
    url_id String,
    title String,
    brand String,
    price String,
    discount String,
    sell_price String,
    sold String,
    product_rate String,
    product_rate_cnt String,
    category_tree String,
    brand_origin String,
    made_in String,
    warranty String,
    description String,
    seller String,
    seller_rate String,
    seller_rate_cnt String,
    additional_info String,
    observed_at String,
    ingested_at DATETIME('Asia/Ho_Chi_Minh'),
    processed_at Nullable(DATETIME('Asia/Ho_Chi_Minh')) DEFAULT NULL,  -- lúc dòng được nạp vào bronze ; NULL = chưa xử lý
    idempotency_key String
)
ENGINE MergeTree
PARTITION BY toDate(ingested_at)
ORDER BY (url_id, observed_at)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;  -- cho lightweight UPDATE processed_at



CREATE TABLE raw_user_review(
    url_id String,
    user_name String,
    joined_duration String,
    reviewed String,
    thank_received String,
    star_score String,
    comment String,
    status String,
    images_urls String,
    rated_at String,
    use_time String,
    prod_properties String,
    observed_at String,
    ingested_at DATETIME('Asia/Ho_Chi_Minh'),
    processed_at Nullable(DATETIME('Asia/Ho_Chi_Minh')) DEFAULT NULL,  -- lúc dòng được nạp vào bronze ; NULL = chưa xử lý
    idempotency_key String
)
ENGINE MergeTree
PARTITION BY toDate(ingested_at)
ORDER BY (url_id, observed_at)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;  -- cho lightweight UPDATE processed_at


-- Migration cho bảng đã tạo trước đó (f_late_data/00_late_setup.sql cũng chạy 2 lệnh này):
-- ALTER TABLE raw_product_snapshot ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
-- ALTER TABLE raw_user_review ADD COLUMN IF NOT EXISTS processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL AFTER ingested_at;
-- ALTER TABLE raw_product_snapshot MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;
-- ALTER TABLE raw_user_review MODIFY SETTING enable_block_number_column = 1, enable_block_offset_column = 1;
