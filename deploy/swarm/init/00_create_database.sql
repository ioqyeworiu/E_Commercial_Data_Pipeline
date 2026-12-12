-- Tạo database Replicated, chạy 1 lần trên 1 replica bất kỳ
CREATE DATABASE IF NOT EXISTS ecommercial_warehouse
ENGINE = Replicated('/clickhouse/databases/ecommercial_warehouse', '{shard}', '{replica}');

-- Kiểm tra: phải thấy engine = Replicated
SELECT name, engine FROM system.databases WHERE name = 'ecommercial_warehouse';
