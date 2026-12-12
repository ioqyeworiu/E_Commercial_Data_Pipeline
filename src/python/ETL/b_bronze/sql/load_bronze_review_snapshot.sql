-- raw_user_review sang bronze bằng SQL thuần, tương đương job Spark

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
    ifNull(toInt32OrNull(lowerUTF8(r.url_id)), 0),                 -- Spark: lower().cast('int')
    lowerUTF8(r.user_name),
    -- Spark: to_hours(...).cast('float'), cột đích là int -> giữ phần nguyên
    ifNull(bronze_double_to_int32(toFloat32(bronze_to_hours(r.joined_duration))), 0),
    bronze_parse_count(r.reviewed),
    bronze_parse_count(r.thank_received),
    toFloat32(bronze_parse_star_score(r.star_score)),
    lowerUTF8(r.status),
    bronze_clean_comment(r.comment),
    lowerUTF8(r.images_urls),
    ifNull(toFloat32(bronze_to_hours(r.rated_at)), 0),             -- đơn vị: giờ
    ifNull(toFloat32(bronze_to_hours(r.use_time)), 0),             -- đơn vị: giờ
    ifNull(bronze_clean_prod_properties(r.prod_properties), ''),
    -- Cắt phần lẻ giây, chuỗi không có offset hiểu là UTC
    ifNull(parseDateTimeBestEffortOrNull(r.observed_at, 'UTC'), toDateTime(0, 'UTC')),
    now('Asia/Ho_Chi_Minh')                                        -- Spark: current_timestamp()
FROM (
    SELECT
        idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score,
        status, comment, images_urls, rated_at, use_time, prod_properties, observed_at
    FROM raw_user_review
    LIMIT 1 BY lowerUTF8(idempotency_key)
) AS r;
