-- =============================================================================
-- spark_gaps.sql - ft.sh spark-gaps: stream Spark có bị gián đoạn không và bao lâu.
-- Mỗi lần ghi micro-batch có 1 giá trị written_at (giờ driver). Khoảng cách giữa 2 lần ghi liên tiếp
-- bình thường ~ trigger (5 s); khoảng lớn = stream đứng (worker/master chết, ClickHouse ghi lỗi, chờ submit lại).
-- =============================================================================
SELECT
    count()                    AS lan_ghi,
    uniqExact(batch_id)        AS batch,
    min(written_at)            AS dau_tien,
    max(written_at)            AS gan_nhat,
    sum(n)                     AS so_dong
FROM
(
    SELECT written_at, any(batch_id) AS batch_id, count() AS n
    FROM ft_test.spark_sink
    GROUP BY written_at
)
FORMAT PrettyCompactMonoBlock;

-- 5 khoảng nghỉ dài nhất giữa 2 lần ghi liên tiếp
SELECT
    prev_at                                                    AS tu,
    written_at                                                 AS den,
    round(dateDiff('millisecond', prev_at, written_at) / 1000, 1) AS nghi_s,
    batch_id                                                   AS batch_sau_khoang_nghi
FROM
(
    SELECT
        written_at,
        batch_id,
        lagInFrame(written_at) OVER (ORDER BY written_at ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS prev_at
    FROM
    (
        SELECT written_at, any(batch_id) AS batch_id
        FROM ft_test.spark_sink
        GROUP BY written_at
    )
)
WHERE prev_at > toDateTime64('2000-01-01 00:00:00', 3)
ORDER BY nghi_s DESC
LIMIT 5
FORMAT PrettyCompactMonoBlock;
