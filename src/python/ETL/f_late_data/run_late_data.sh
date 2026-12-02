#!/usr/bin/env bash
# =====================================================================================
# Nạp raw -> bronze theo ngày ingest và xử lý riêng dữ liệu đến muộn (f_late_data). Toàn bộ là SQL ClickHouse.
# Chạy từ Git Bash (Windows) hoặc Linux, cần container clickhouse_server.
#
#   bash src/python/ETL/f_late_data/run_late_data.sh setup                 # UDF + cột processed_at + bảng tạm + log
#   bash src/python/ETL/f_late_data/run_late_data.sh day 2026-11-01        # bronze (đúng hạn) rồi late của 1 ngày
#   bash src/python/ETL/f_late_data/run_late_data.sh range 2026-10-08 2026-11-15
#   bash src/python/ETL/f_late_data/run_late_data.sh backfill              # mọi ngày ingest còn dòng chưa xử lý
#   bash src/python/ETL/f_late_data/run_late_data.sh bronze 2026-11-01     # chỉ luồng đúng hạn
#   bash src/python/ETL/f_late_data/run_late_data.sh late 2026-11-01       # chỉ luồng dữ liệu đến muộn
#   bash src/python/ETL/f_late_data/run_late_data.sh status                # tình trạng theo ngày + late_data_log
#   bash src/python/ETL/f_late_data/run_late_data.sh reset                 # processed_at = NULL (sau khi TRUNCATE bronze)
#
# Ngày = ngày ingest D = toDate(ingested_at), dạng YYYY-MM-DD.
#   bronze D : b_bronze/sql/daily/load_bronze_*_daily.sql. Nạp dòng KHÔNG muộn, processed_at IS NULL, gán processed_at.
#   late D   : f_late_data/01 -> 04. Phát hiện dòng muộn -> late_raw_* -> bronze -> gán processed_at -> log -> TRUNCATE.
# Mỗi lần chạy 1 ngày lấy processed_at = now() (giờ Việt Nam) 1 lần, dùng chung cho bronze.ingested_at và raw.processed_at.
# Hai luồng không giao nhau (muộn / không muộn) và cùng chỉ lấy processed_at IS NULL: chạy lại bao nhiêu lần cũng
# không nạp trùng. day / range / backfill tự chạy trước những ngày còn dòng trong bảng tạm (lần trước dừng giữa chừng).
#
# Biến môi trường: CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB, CLICKHOUSE_CONTAINER,
#   LATE_RETRIES (mặc định 3), LATE_RETRY_WAIT (giây, mặc định 30): day / range / backfill thử lại 1 ngày khi lỗi
# =====================================================================================
set -euo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash: không đổi đường dẫn trong tham số docker

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
LATE="$ROOT/src/python/ETL/f_late_data"
BRONZE_SQL="$ROOT/src/python/ETL/b_bronze/sql"
DAILY="$BRONZE_SQL/daily"

CH_USER="${CLICKHOUSE_USER:-clickhouse}"
CH_PASSWORD="${CLICKHOUSE_PASSWORD:-123456}"
CH_DB="${CLICKHOUSE_DB:-ecommercial_warehouse}"
CH_CONTAINER="${CLICKHOUSE_CONTAINER:-clickhouse_server}"

# ---------------------------------------------------------------- helpers
chq() {   # 1 câu lệnh
    docker exec "$CH_CONTAINER" clickhouse-client --user="$CH_USER" --password="$CH_PASSWORD" -d "$CH_DB" -q "$1"
}
chf() {   # chf file.sql [--param_x=y ...]: chạy cả file SQL
    local f=$1; shift
    echo "    $(basename "$f")"
    docker exec -i "$CH_CONTAINER" clickhouse-client --user="$CH_USER" --password="$CH_PASSWORD" -d "$CH_DB" \
        "$@" --multiquery < "$f"
}
now_vn() { chq "SELECT formatDateTime(now('Asia/Ho_Chi_Minh'), '%F %T')"; }
check_date() {
    [[ "$1" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "Ngày không hợp lệ: '$1' (cần dạng YYYY-MM-DD)" >&2; exit 2; }
}
usage() { sed -n '3,23p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; }

# ---------------------------------------------------------------- steps
step_setup() {
    echo "== [setup] UDF bronze, cột raw.processed_at, bảng tạm, late_data_log"
    chf "$BRONZE_SQL/bronze_udf.sql"
    chf "$LATE/00_late_setup.sql"
}

step_bronze() {   # luồng đúng hạn của ngày ingest $1
    local d=$1 ts
    check_date "$d"
    ts=$(now_vn)
    echo "== [bronze $d] dòng đúng hạn -> bronze, processed_at = $ts"
    chf "$DAILY/load_bronze_product_snapshot_daily.sql" --param_run_date="$d" --param_processed_at="$ts"
    chf "$DAILY/load_bronze_review_snapshot_daily.sql" --param_run_date="$d" --param_processed_at="$ts"
}

step_late() {     # luồng dữ liệu đến muộn của ngày ingest $1
    local d=$1 ts n
    check_date "$d"
    ts=$(now_vn)
    echo "== [late $d] phát hiện dữ liệu đến muộn, processed_at = $ts"
    chf "$LATE/01_detect_late_data.sql" --param_run_date="$d"
    n=$(chq "SELECT (SELECT count() FROM late_raw_product_snapshot) + (SELECT count() FROM late_raw_user_review)")
    if [ "$n" -eq 0 ]; then
        echo "    không có dòng đến muộn chưa xử lý"
        return
    fi
    echo "    $n dòng đến muộn -> bronze"
    chf "$LATE/02_load_late_to_bronze.sql" --param_processed_at="$ts"
    chf "$LATE/03_mark_processed.sql" --param_run_date="$d" --param_processed_at="$ts"
    chf "$LATE/04_log_and_cleanup.sql" --param_run_date="$d" --param_processed_at="$ts"
}

step_day() {
    local d=$1 s=$SECONDS
    step_bronze "$d"
    step_late "$d"
    echo "== [day $d] xong sau $(( SECONDS - s ))s"
}

leftover_dates() {   # ngày ingest còn dòng trong bảng tạm = lần chạy trước dừng giữa chừng
    chq "SELECT DISTINCT toString(toDate(ingested_at)) AS d FROM (
            SELECT ingested_at FROM bronze_product_snapshot__day_stage
            UNION ALL SELECT ingested_at FROM bronze_user_review__day_stage
            UNION ALL SELECT ingested_at FROM late_raw_product_snapshot
            UNION ALL SELECT ingested_at FROM late_raw_user_review)
         ORDER BY d"
}

pending_dates() {    # ngày ingest còn dòng raw có processed_at IS NULL
    chq "SELECT DISTINCT toString(toDate(ingested_at)) AS d FROM (
            SELECT ingested_at FROM raw_product_snapshot WHERE processed_at IS NULL
            UNION ALL SELECT ingested_at FROM raw_user_review WHERE processed_at IS NULL)
         ORDER BY d"
}

date_range() {       # mọi ngày từ $1 đến $2 (đã kiểm tra ở main)
    chq "SELECT toString(toDate('$1') + number) FROM numbers(toUInt64(dateDiff('day', toDate('$1'), toDate('$2')) + 1))"
}

run_days() {         # chạy step_day cho từng ngày ; ngày còn dở trong bảng tạm chạy trước
    local days d s=$SECONDS
    days=$( { leftover_dates; printf '%s\n' "$@"; } | awk 'NF && !seen[$0]++' )
    if [ -z "$days" ]; then
        echo "Không có ngày nào cần xử lý."
        return
    fi
    for d in $days; do
        day_with_retry "$d"
    done
    echo "== $(echo "$days" | wc -l | tr -d ' ') ngày, tổng $(( SECONDS - s ))s"
}

# Thử lại cả ngày khi lỗi. Trên bind mount Windows, ClickHouse đôi khi không đổi tên được part mới
# ("filesystem error: in rename: Permission denied") vài phút liền. Mọi bước đều chạy lại an toàn:
# bảng tạm giữ dòng của lần lỗi, key đã vào bronze thì bị bỏ qua.
LATE_RETRIES="${LATE_RETRIES:-3}"
LATE_RETRY_WAIT="${LATE_RETRY_WAIT:-30}"
day_with_retry() {
    local d=$1 attempt=1 rc
    while true; do
        set +e
        # Subshell riêng: set -e có hiệu lực bên trong nên bước lỗi dừng ngay. Bash BỎ QUA set -e khi lời gọi
        # nằm trong if / && / ||, kể cả trong subshell. Vì vậy chỉ gọi day_with_retry và run_days như lệnh thường.
        ( set -e; step_day "$d" )
        rc=$?
        set -e
        [ "$rc" -eq 0 ] && return 0
        if [ "$attempt" -ge "$LATE_RETRIES" ]; then
            echo "!! [day $d] lỗi sau $attempt lần thử (rc=$rc), dừng. Bảng tạm giữ nguyên, chạy lại lệnh để tiếp tục." >&2
            return "$rc"
        fi
        echo "!! [day $d] lỗi (rc=$rc), thử lại lần $(( attempt + 1 ))/$LATE_RETRIES sau ${LATE_RETRY_WAIT}s" >&2
        attempt=$(( attempt + 1 ))
        sleep "$LATE_RETRY_WAIT"
    done
}

step_reset() {
    echo "== [reset] raw.processed_at = NULL, TRUNCATE bảng tạm (late_data_log giữ nguyên)"
    echo "   Dùng sau khi TRUNCATE bronze. Nếu bronze còn dữ liệu, chạy lại backfill cũng không nạp trùng:"
    echo "   các key đã có trong bronze chỉ được gán lại processed_at."
    chq "ALTER TABLE raw_product_snapshot UPDATE processed_at = NULL WHERE processed_at IS NOT NULL SETTINGS mutations_sync = 1"
    chq "ALTER TABLE raw_user_review UPDATE processed_at = NULL WHERE processed_at IS NOT NULL SETTINGS mutations_sync = 1"
    local t
    for t in bronze_product_snapshot__day_stage bronze_user_review__day_stage late_raw_product_snapshot late_raw_user_review; do
        chq "TRUNCATE TABLE IF EXISTS $t"
    done
}

# ---------------------------------------------------------------- main
[ $# -eq 0 ] && { usage; exit 2; }
cmd=$1; shift
chq "SELECT 1" > /dev/null || { echo "Không kết nối được ClickHouse (container $CH_CONTAINER)" >&2; exit 1; }
case "$cmd" in
    setup)    step_setup ;;
    bronze)   [ $# -eq 1 ] || { usage; exit 2; }; step_bronze "$1" ;;
    late)     [ $# -eq 1 ] || { usage; exit 2; }; step_late "$1" ;;
    day)      [ $# -eq 1 ] || { usage; exit 2; }; check_date "$1"; run_days "$1" ;;
    range)    [ $# -eq 2 ] || { usage; exit 2; }
              check_date "$1"; check_date "$2"
              [[ "$1" > "$2" ]] && { echo "Ngày đầu ($1) sau ngày cuối ($2)" >&2; exit 2; }
              run_days $(date_range "$1" "$2") ;;
    backfill) run_days $(pending_dates) ;;
    status)   chf "$LATE/status_late_data.sql" ;;
    reset)    step_reset ;;
    *)        usage; exit 2 ;;
esac
