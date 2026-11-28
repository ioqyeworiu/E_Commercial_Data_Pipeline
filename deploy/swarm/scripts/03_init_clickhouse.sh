#!/usr/bin/env bash
# =============================================================================
# 03_init_clickhouse.sh - CHẠY TRÊN MANAGER sau khi 3 keeper + 3 clickhouse Running.
# Tạo database Replicated (init/00_create_database.sql) qua clickhouse-1, rồi in
# trạng thái replica trên cả 3 server. Dùng user/mật khẩu trong secrets/*.txt.
#
#   ./03_init_clickhouse.sh              # tạo DB + kiểm tra
#   ./03_init_clickhouse.sh ddl          # tạo DB + chạy ddl raw->mart từ thư mục repo (xem biến DDL_DIR)
# Biến: CLICKHOUSE_IMAGE (từ env/stack.env), DDL_DIR (mặc định ../../src/sql_script/clickhouse/ddl)
# =============================================================================
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; . "${HERE}/env/stack.env"; set +a

CH_USER="$(cat "${HERE}/secrets/clickhouse_admin_username.txt")"
CH_PASS="$(cat "${HERE}/secrets/clickhouse_admin_password.txt")"
DDL_DIR="${DDL_DIR:-${HERE}/../../src/sql_script/clickhouse/ddl}"

ch() {  # ch <host> [clickhouse-client args...]  (stdin được chuyển tiếp)
  local host="$1"; shift
  docker run --rm -i --network clickhouse-net "${CLICKHOUSE_IMAGE}" \
    clickhouse-client --host "${host}" --user "${CH_USER}" --password "${CH_PASS}" "$@"
}

echo "== tạo Replicated database trên clickhouse-1 =="
ch clickhouse-1 --multiquery < "${HERE}/init/00_create_database.sql"

if [ "${1:-}" = "ddl" ]; then
  # Thứ tự: raw -> bronze -> silver -> gold -> mart. Chạy trên 1 replica, các replica còn lại tự nhận DDL.
  # Các file DDL dùng tên bảng trần: cần --database. (UDF mart_price_band... nằm trong mart_ddl.sql -> lưu ở Keeper.)
  for f in raw_ddl bronze_ddl silver_ddl gold_ddl mart_ddl; do
    echo "== ${f}.sql =="
    ch clickhouse-1 --database ecommercial_warehouse --multiquery < "${DDL_DIR}/${f}.sql"
  done
fi

echo "== kiểm tra replica =="
for h in clickhouse-1 clickhouse-2 clickhouse-3; do
  echo "--- ${h} ---"
  ch "${h}" -q "SELECT name, engine FROM system.databases WHERE name='ecommercial_warehouse'"
  ch "${h}" -q "SELECT count() AS tables, countIf(engine LIKE 'Replicated%') AS replicated FROM system.tables WHERE database='ecommercial_warehouse'"
done
ch clickhouse-1 -q "SELECT * FROM system.clusters WHERE cluster='warehouse_cluster' FORMAT PrettyCompactMonoBlock"
