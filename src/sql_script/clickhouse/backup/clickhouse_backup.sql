BACKUP DATABASE ecommercial_warehouse 
TO File('/var/lib/clickhouse/backups/ecommercial_warehouse_bk1.zip') 
SETTINGS max_execution_time = 0 
ASYNC;


SELECT id, name, status, error, start_time, end_time 
FROM system.backups 
ORDER BY start_time DESC;
