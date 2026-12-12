-- drop_database.sql - ft.sh cleanup chạy trên TỪNG replica (DROP DATABASE của engine Replicated chỉ có tác dụng
-- trên server nhận lệnh). Không đụng tới ecommercial_warehouse.
DROP DATABASE IF EXISTS ft_test SYNC;
