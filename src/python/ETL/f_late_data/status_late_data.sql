-- =====================================================================================
-- f_late_data: tình trạng xử lý theo ngày ingest (chỉ đọc). Chạy: bash run_late_data.sh status
-- Quét toàn bộ raw (đọc ingested_at, observed_at, processed_at): vài giây với bộ test 10 triệu dòng.
-- =====================================================================================

-- 1) Mỗi ngày ingest: bao nhiêu dòng, bao nhiêu dòng muộn, bao nhiêu dòng còn chờ xử lý (processed_at IS NULL)
SELECT
    table_name,
    ingest_date,
    total_rows,
    late_rows,
    round(100 * late_rows / total_rows, 3) AS late_pct,
    processed_rows,
    pending_on_time,
    pending_late
FROM (
    SELECT
        'raw_product_snapshot' AS table_name,
        toDate(ingested_at) AS ingest_date,
        count() AS total_rows,
        countIf(bronze_is_late(observed_at, ingested_at)) AS late_rows,
        countIf(processed_at IS NOT NULL) AS processed_rows,
        countIf(processed_at IS NULL AND NOT bronze_is_late(observed_at, ingested_at)) AS pending_on_time,
        countIf(processed_at IS NULL AND bronze_is_late(observed_at, ingested_at)) AS pending_late
    FROM raw_product_snapshot
    GROUP BY ingest_date
    UNION ALL
    SELECT
        'raw_user_review',
        toDate(ingested_at),
        count(),
        countIf(bronze_is_late(observed_at, ingested_at)),
        countIf(processed_at IS NOT NULL),
        countIf(processed_at IS NULL AND NOT bronze_is_late(observed_at, ingested_at)),
        countIf(processed_at IS NULL AND bronze_is_late(observed_at, ingested_at))
    FROM raw_user_review
    GROUP BY 2
)
ORDER BY table_name, ingest_date
FORMAT PrettyCompactMonoBlock;

-- 2) Bảng tạm: bình thường đều rỗng. Có dòng = lần chạy của ngày đó dừng giữa chừng, chạy lại ngày đó.
SELECT stage_table, rows_left, ingest_dates
FROM (
    SELECT 'bronze_product_snapshot__day_stage' AS stage_table, count() AS rows_left,
           arrayStringConcat(arrayMap(d -> toString(d), groupUniqArray(toDate(ingested_at))), ', ') AS ingest_dates
    FROM bronze_product_snapshot__day_stage
    UNION ALL
    SELECT 'bronze_user_review__day_stage', count(),
           arrayStringConcat(arrayMap(d -> toString(d), groupUniqArray(toDate(ingested_at))), ', ')
    FROM bronze_user_review__day_stage
    UNION ALL
    SELECT 'late_raw_product_snapshot', count(),
           arrayStringConcat(arrayMap(d -> toString(d), groupUniqArray(toDate(ingested_at))), ', ')
    FROM late_raw_product_snapshot
    UNION ALL
    SELECT 'late_raw_user_review', count(),
           arrayStringConcat(arrayMap(d -> toString(d), groupUniqArray(toDate(ingested_at))), ', ')
    FROM late_raw_user_review
)
ORDER BY stage_table
FORMAT PrettyCompactMonoBlock;

-- 3) Lịch sử dữ liệu muộn đã xử lý (late_data_log), gộp theo ngày ingest.
--    observed_dates = các ngày quan sát cần dựng lại ở silver / gold / mart.
SELECT
    table_name,
    ingest_date,
    sum(late_rows) AS late_rows,
    sum(late_keys) AS late_keys,
    sum(inserted_keys) AS inserted_keys,
    sum(already_in_bronze) AS already_in_bronze,
    max(late_days) AS max_late_days,
    arrayStringConcat(arrayMap(d -> toString(d), arraySort(groupUniqArray(observed_date))), ', ') AS observed_dates,
    max(processed_at) AS last_processed_at
FROM late_data_log
GROUP BY table_name, ingest_date
ORDER BY table_name, ingest_date
FORMAT PrettyCompactMonoBlock;
