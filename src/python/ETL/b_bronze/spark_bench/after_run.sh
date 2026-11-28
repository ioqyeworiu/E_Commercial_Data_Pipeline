#!/usr/bin/env bash
# Sau mỗi lần chạy: số đo phía ClickHouse, fingerprint kết quả, tóm tắt event log, rồi dọn cho lần sau.
#   bash after_run.sh <label>            # đo + TRUNCATE bảng nháp + xoá thư mục local của worker
#   KEEP=1 bash after_run.sh <label>     # đo, không dọn
set -u
export MSYS_NO_PATHCONV=1
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../../../.." && pwd)"
label=$1; OUT="$HERE/results/$label"
CH="docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=123456 -d ecommercial_warehouse"
T=bronze_product_snapshot__sparkbench

t0=$(grep -o 'start_epoch=[0-9]*' "$OUT/timing.txt" | cut -d= -f2)
t1=$(grep -o 'end_epoch=[0-9]*' "$OUT/timing.txt" | cut -d= -f2)
[ -n "$t0" ] && [ -n "$t1" ] || { echo "timing.txt thiếu start/end_epoch"; exit 1; }

$CH --multiquery --param_t0="$t0" --param_t1="$t1" < "$HERE/ch_side.sql" > "$OUT/ch_side.tsv"
# fingerprint: kỳ vọng 10000000 dòng, 10000000 key, content_hash 9980225000634678051 (bronze 14/11)
$CH --param_tbl="$T" -f TSVWithNames < "$REPO/docs/disk_usage/fingerprint.sql" > "$OUT/fingerprint.tsv"
python "$(cygpath -w "$HERE/parse_eventlog.py")" "$label" > "$OUT/eventlog_summary.txt" 2>&1
cat "$OUT/timing.txt"; echo; cat "$OUT/fingerprint.tsv"; echo; cat "$OUT/ch_side.tsv"; echo; cat "$OUT/eventlog_summary.txt"

if [ -z "${KEEP:-}" ]; then
    $CH -q "TRUNCATE TABLE $T"
    for w in spark_worker_1 spark_worker_2; do
        docker exec "$w" bash -c 'rm -rf /opt/spark/local/*' 2>/dev/null
    done
    echo "đã TRUNCATE $T và xoá local/ của worker"
fi
