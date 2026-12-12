-- =============================================================================
-- status_replica.sql - 1 dòng trạng thái của replica đang kết nối (ft.sh status ch). TSV, thứ tự cột
-- khớp tiêu đề trong lib/status.sh:
--   HOST UPTIME_S DATABASES REPL_TABLES READONLY MAX_DELAY_S QUEUE KEEPER
-- DATABASES liệt kê ecommercial_warehouse / ft_test kèm engine: replica nào thiếu database sẽ lộ ra ở đây.
-- READONLY > 0: bảng Replicated mất kết nối Keeper (không ghi được).
-- =============================================================================
SELECT
    hostName(),
    uptime(),
    (SELECT ifNull(nullIf(arrayStringConcat(arraySort(groupArray(concat(name, ':', engine))), ','), ''), '-')
       FROM system.databases WHERE name IN ('ecommercial_warehouse', 'ft_test')),
    (SELECT count() FROM system.replicas),
    (SELECT countIf(is_readonly OR is_session_expired) FROM system.replicas),
    (SELECT max(absolute_delay) FROM system.replicas),
    (SELECT sum(queue_size) FROM system.replicas),
    (SELECT ifNull(nullIf(any(host), ''), '-') FROM system.zookeeper_connection)
FORMAT TSV;
