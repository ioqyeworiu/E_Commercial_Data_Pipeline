-- =============================================================================
-- create_database.sql - database thử nghiệm ft_test (engine Replicated, giống init/00_create_database.sql).
-- Chạy trên TỪNG replica (ft.sh setup làm việc này): CREATE DATABASE của engine Replicated KHÔNG tự lan
-- sang server khác, mỗi server phải tự tạo để tham gia ({shard} {replica} lấy từ macros/chN.xml).
-- Bảng tạo bên trong (create_tables.sql) thì chỉ cần chạy 1 lần, DDL log trong Keeper tự lan.
-- =============================================================================
CREATE DATABASE IF NOT EXISTS ft_test
ENGINE = Replicated('/clickhouse/databases/ft_test', '{shard}', '{replica}');
