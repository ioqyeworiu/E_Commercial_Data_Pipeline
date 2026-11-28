-- Số đo phía ClickHouse của 1 lần chạy job Spark (cửa sổ thời gian [t0, t1], epoch giây).
-- Chạy: clickhouse-client --param_t0=<start_epoch> --param_t1=<end_epoch> --multiquery < ch_side.sql
-- Chỉ lấy câu lệnh do JDBC driver của Spark gửi (http_user_agent chứa 'apache.spark').
SYSTEM FLUSH LOGS;

-- 1) SELECT / INSERT: số lệnh, thời gian, CPU, RAM đỉnh, spill phía ClickHouse
SELECT
    query_kind,
    count()                                                              AS queries,
    countIf(type != 'QueryFinish')                                       AS failed,
    round(sum(query_duration_ms) / 1000, 1)                              AS total_s,
    round(max(query_duration_ms) / 1000, 1)                              AS max_s,
    round(sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6, 1) AS cpu_s,
    formatReadableSize(max(memory_usage))                                AS peak_mem,
    formatReadableSize(sum(ProfileEvents['ExternalProcessingCompressedBytesTotal'])) AS spill_compressed,
    sum(read_rows)                                                       AS read_rows,
    sum(written_rows)                                                    AS written_rows
FROM system.query_log
WHERE event_time BETWEEN toDateTime({t0:UInt32}) AND toDateTime({t1:UInt32}) + 60
  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  AND http_user_agent LIKE '%apache.spark%'
GROUP BY query_kind
ORDER BY query_kind
FORMAT TSVWithNames;

-- 2) Các câu SELECT dài nhất (câu đọc raw chính + query dò schema)
SELECT
    round(query_duration_ms / 1000, 1)                                   AS dur_s,
    formatReadableSize(memory_usage)                                     AS peak_mem,
    formatReadableSize(ProfileEvents['ExternalProcessingCompressedBytesTotal']) AS spill_compressed,
    read_rows, result_rows,
    replaceRegexpAll(substring(query, 1, 160), '\\s+', ' ')              AS query_head,
    replaceRegexpAll(substring(query, length(query) - 80), '\\s+', ' ')  AS query_tail
FROM system.query_log
WHERE event_time BETWEEN toDateTime({t0:UInt32}) AND toDateTime({t1:UInt32}) + 60
  AND type = 'QueryFinish' AND query_kind = 'Select'
  AND http_user_agent LIKE '%apache.spark%'
ORDER BY query_duration_ms DESC
LIMIT 4
FORMAT TSVWithNames;

-- 3) Part mới / merge trên bảng nháp trong lúc chạy
SELECT
    event_type,
    count()                                                              AS events,
    sum(rows)                                                            AS rows,
    round(sum(duration_ms) / 1000, 1)                                    AS total_s
FROM system.part_log
WHERE event_time BETWEEN toDateTime({t0:UInt32}) AND toDateTime({t1:UInt32}) + 60
  AND database = 'ecommercial_warehouse' AND table = 'bronze_product_snapshot__sparkbench'
GROUP BY event_type
ORDER BY event_type
FORMAT TSVWithNames;
