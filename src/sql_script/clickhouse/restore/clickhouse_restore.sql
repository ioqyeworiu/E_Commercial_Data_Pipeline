-- (Tùy chọn) Xóa database cũ nếu muốn khôi phục đè lại từ đầu
DROP DATABASE IF EXISTS ecommercial_warehouse ON CLUSTER ten_cluster_cua_ban SYNC;

RESTORE DATABASE ecommercial_warehouse 
FROM File('/var/lib/clickhouse/backups/ecommercial_warehouse_bk1.zip') 
SETTINGS max_execution_time = 0 
ASYNC;
