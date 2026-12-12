#!/usr/bin/env bash
# Tạo database Replicated. Tham số ddl để chạy thêm DDL raw đến mart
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
  # Chạy DDL theo thứ tự raw đến mart trên 1 replica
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
