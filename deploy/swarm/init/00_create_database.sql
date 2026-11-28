-- =============================================================================
-- 00_create_database.sql - tạo database Replicated (chạy 1 LẦN, trên 1 replica bất kỳ)
--
-- Replicated database lưu DDL log trong Keeper; mọi replica tự áp dụng DDL (CREATE TABLE /
-- VIEW / ALTER ...) chạy trên bất kỳ replica nào => KHÔNG cần sửa ddl/*.sql, KHÔNG cần ON CLUSTER.
-- MergeTree / ReplacingMergeTree trong ddl/{raw,bronze,silver,gold,mart}_ddl.sql tự được tạo thành
-- ReplicatedMergeTree / ReplicatedReplacingMergeTree.
-- Chi tiết + hạn chế: docs/swarm/REPLICATED_DATABASE.md
--
-- Đường dẫn Keeper '/clickhouse/databases/ecommercial_warehouse' và macros {shard} {replica}
-- (config/clickhouse/macros/chN.xml) KHÔNG được đổi sau khi tạo.
-- =============================================================================
CREATE DATABASE IF NOT EXISTS ecommercial_warehouse
ENGINE = Replicated('/clickhouse/databases/ecommercial_warehouse', '{shard}', '{replica}');

-- Kiểm tra: phải thấy engine = Replicated
SELECT name, engine FROM system.databases WHERE name = 'ecommercial_warehouse';
