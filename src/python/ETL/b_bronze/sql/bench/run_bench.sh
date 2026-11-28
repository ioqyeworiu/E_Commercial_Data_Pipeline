#!/usr/bin/env bash
# =====================================================================================
# Đo hiệu năng các loader bronze bằng SQL (../load_bronze_*.sql) và so kết quả với bảng bronze do Spark tạo.
# Chạy từ Git Bash (Windows) hoặc Linux, cần container clickhouse_server:
#   bash src/python/ETL/b_bronze/sql/bench/run_bench.sh            # đo tất cả (~25-30 phút với bộ test 10 triệu dòng)
#   RUNS=1 REPS=1 bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # chạy nhanh
#   STAGES="loader_mt fn review" bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # chỉ vài bước
#   Các bước: dedup loader_null loader_mt threads fn review compare (mặc định: tất cả)
#
# Máy chỉ có ~7,6 GB RAM cho WSL. Nên tắt bớt ứng dụng khác trước khi đo. Lần đo 16/11 bị Claude Code dừng
# ở bước loader_mt vì RAM của máy (không phải của ClickHouse) xuống quá thấp. Khi máy ít RAM, chạy từng nhóm
# bước với cùng RUN_ID để gom chung 1 bộ kết quả:
#   RUN_ID=20261116_223752 STAGES="loader_mt" bash .../run_bench.sh ; RUN_ID=20261116_223752 STAGES="fn" bash .../run_bench.sh
#   (không chạy lại cùng 1 bước với cùng RUN_ID: các câu cùng nhãn sẽ bị cộng dồn trong summary.csv)
#
# KHÔNG đụng bronze thật. Loader được đổi bảng đích (sed) sang:
#   bronze_*__sqlbench : MergeTree, cùng cấu trúc bronze  -> đo trọn vẹn (đọc + loại trùng + chuẩn hoá + ghi part + merge)
#   bronze_*__sqlnull  : ENGINE = Null                    -> đo phần đọc + loại trùng + chuẩn hoá, bỏ phần ghi đĩa
# Hai bảng này bị xoá khi chạy xong (KEEP_TABLES=1 để giữ lại). UDF bronze_* được cài lại (CREATE OR REPLACE) và giữ nguyên.
# Mỗi câu lệnh được gắn log_comment = bronze_sql_bench:<RUN_ID>:<nhãn>; số đo lấy từ system.query_log / part_log.
# Kết quả: results/<RUN_ID>_*.csv / .txt (đường dẫn in ở cuối).
#
# Biến môi trường: CLICKHOUSE_USER, CLICKHOUSE_PASSWORD, CLICKHOUSE_DB, RUNS (3), REPS (2), OUT_DIR, KEEP_TABLES,
#                  STAGES, RUN_ID, REPORT_ONLY
# =====================================================================================
set -euo pipefail
export MSYS_NO_PATHCONV=1

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SQL_DIR="$(cd "$HERE/.." && pwd)"
CH_USER="${CLICKHOUSE_USER:-clickhouse}"
CH_PASSWORD="${CLICKHOUSE_PASSWORD:-123456}"
CH_DB="${CLICKHOUSE_DB:-ecommercial_warehouse}"
RUNS="${RUNS:-3}"     # số lần chạy mỗi loader
REPS="${REPS:-2}"     # số lần chạy mỗi câu đo thành phần (lấy min)
# REPORT_ONLY=<RUN_ID>: chỉ xuất lại số đo của lần chạy đó.
# RUN_ID=<id>: cho nhiều lần gọi (mỗi lần vài STAGES) ghi chung 1 bộ kết quả; wall.csv được nối thêm.
RUN_ID="${REPORT_ONLY:-${RUN_ID:-$(date +%Y%m%d_%H%M%S)}}"
OUT_DIR="${OUT_DIR:-$HERE/results}"
mkdir -p "$OUT_DIR"
WALL="$OUT_DIR/${RUN_ID}_wall.csv"
ENV_FILE="$OUT_DIR/${RUN_ID}_env.txt"
[ -z "${REPORT_ONLY:-}" ] && [ ! -s "$WALL" ] && echo "label,status,wall_sec" > "$WALL"

RAW_P_COLS="idempotency_key, url_id, observed_at, title, brand, price, discount, sell_price, sold, product_rate, product_rate_cnt, category_tree, brand_origin, made_in, warranty, description, seller, seller_rate, seller_rate_cnt, additional_info"
RAW_P_ANY="any(url_id), any(observed_at), any(title), any(brand), any(price), any(discount), any(sell_price), any(sold), any(product_rate), any(product_rate_cnt), any(category_tree), any(brand_origin), any(made_in), any(warranty), any(description), any(seller), any(seller_rate), any(seller_rate_cnt), any(additional_info)"
RAW_R_COLS="idempotency_key, url_id, user_name, joined_duration, reviewed, thank_received, star_score, status, comment, images_urls, rated_at, use_time, prod_properties, observed_at"
RAW_R_ANY="any(url_id), any(user_name), any(joined_duration), any(reviewed), any(thank_received), any(star_score), any(status), any(comment), any(images_urls), any(rated_at), any(use_time), any(prod_properties), any(observed_at)"

# ---------------------------------------------------------------- helpers
q() {   # q <nhãn> [tham số client...] < sql : chạy SQL từ stdin, gắn nhãn vào query_log
    local label=$1; shift
    docker exec -i clickhouse_server clickhouse-client --user="$CH_USER" --password="$CH_PASSWORD" -d "$CH_DB" \
        --multiquery --log_comment="bronze_sql_bench:$RUN_ID:$label" "$@"
}
qs() {  # câu lệnh ngắn, không gắn nhãn
    docker exec clickhouse_server clickhouse-client --user="$CH_USER" --password="$CH_PASSWORD" -d "$CH_DB" -q "$1"
}
timed() {   # timed <nhãn> lệnh... : ghi thời gian thực (phía client) vào $WALL, lỗi không dừng script
    local label=$1; shift
    local t0 t1 st=ok
    t0=$(date +%s.%N)
    "$@" || st=FAIL
    t1=$(date +%s.%N)
    awk -v l="$label" -v s="$st" -v a="$t0" -v b="$t1" 'BEGIN { printf "%s,%s,%.2f\n", l, s, b - a }' | tee -a "$WALL"
}
run_q() {   # run_q <nhãn> <sql> [tham số client...]
    local label=$1 sql=$2; shift 2
    printf '%s\n' "$sql" | timed "$label" q "$label" "$@"
}
loader_sql() {   # loader_sql product|review sqlbench|sqlnull : in loader với bảng đích đã đổi tên
    local kind=$1 suffix=$2 tbl file
    if [ "$kind" = product ]; then tbl=bronze_product_snapshot; else tbl=bronze_user_review; fi
    file="$SQL_DIR/load_bronze_${kind}_snapshot.sql"
    if ! grep -q "^INSERT INTO $tbl (" "$file"; then echo "!! không tìm thấy 'INSERT INTO $tbl (' trong $file" >&2; return 1; fi
    sed "s/^INSERT INTO $tbl (/INSERT INTO ${tbl}__${suffix} (/" "$file"
}
run_loader() {   # run_loader <nhãn> product|review sqlbench|sqlnull [tham số client...]
    local label=$1 kind=$2 suffix=$3; shift 3
    loader_sql "$kind" "$suffix" | timed "$label" q "$label" "$@"
}
STAGES="${STAGES:-dedup loader_null loader_mt threads fn review compare}"   # chọn bước đo, cách nhau dấu cách
want() { case " $STAGES " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }
wait_merges() {  # đợi merge nền của bảng xong (tối đa 10 phút)
    local tbl=$1 i n
    for i in $(seq 1 120); do
        n=$(qs "SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = '$tbl'")
        [ "$n" = 0 ] && return 0
        sleep 5
    done
    echo "!! merge của $tbl chưa xong sau 10 phút"
}

if [ -z "${REPORT_ONLY:-}" ]; then   # ---- bước 0-6: đo (bỏ qua khi REPORT_ONLY)
# ---------------------------------------------------------------- 0. chuẩn bị
echo "### $(date '+%F %T') run_bench.sh RUN_ID=$RUN_ID RUNS=$RUNS REPS=$REPS STAGES=\"$STAGES\""
ENV_OUT=$ENV_FILE; [ -s "$ENV_FILE" ] && ENV_OUT=/dev/null   # gọi lần 2+ cùng RUN_ID: không ghi đè env.txt
{
    echo "run_id=$RUN_ID"
    echo "clickhouse=$(qs 'SELECT version()')"
    echo "max_threads=$(qs "SELECT getSetting('max_threads')")"
    echo "cgroup_memory=$(qs "SELECT formatReadableSize(value) FROM system.asynchronous_metrics WHERE metric = 'CGroupMemoryTotal'")"
    echo "container_limits=$(docker inspect clickhouse_server --format 'cpus={{.HostConfig.NanoCpus}} mem={{.HostConfig.Memory}}')"
    echo "raw_product_snapshot=$(qs 'SELECT count() FROM raw_product_snapshot') rows, $(qs "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'raw_product_snapshot'") parts"
    echo "raw_user_review=$(qs 'SELECT count() FROM raw_user_review') rows"
} | tee "$ENV_OUT"

echo "== [0] cài UDF + tạo bảng đo"
timed udf_install q udf_install < "$SQL_DIR/bronze_udf.sql"
for t in bronze_product_snapshot bronze_user_review; do
    qs "DROP TABLE IF EXISTS ${t}__sqlbench"
    qs "DROP TABLE IF EXISTS ${t}__sqlnull"
    qs "CREATE TABLE ${t}__sqlbench AS $t"
    qs "CREATE TABLE ${t}__sqlnull AS $t ENGINE = Null"
done

# ---------------------------------------------------------------- 1. product: đọc + các cách loại trùng (FORMAT Null)
if want dedup; then
echo "== [1] product: quét raw + 5 cách loại trùng (không chuẩn hoá, không ghi)"
run_q p_warmup "SELECT $RAW_P_COLS FROM raw_product_snapshot FORMAT Null"
for r in $(seq 1 "$REPS"); do
    run_q "p_scan_r$r" "SELECT $RAW_P_COLS FROM raw_product_snapshot FORMAT Null"

    # D1 = câu RAW_DEDUP_QUERY của job Spark đã commit (cityHash64, subquery nhúng 2 lần)
    run_q "p_dedup_d1_spark_hash_r$r" "
SELECT $RAW_P_COLS FROM raw_product_snapshot
WHERE cityHash64(idempotency_key) NOT IN (SELECT h FROM (SELECT cityHash64(idempotency_key) AS h FROM raw_product_snapshot) GROUP BY h HAVING count() > 1)
UNION ALL
SELECT idempotency_key, $RAW_P_ANY FROM raw_product_snapshot
WHERE cityHash64(idempotency_key) IN (SELECT h FROM (SELECT cityHash64(idempotency_key) AS h FROM raw_product_snapshot) GROUP BY h HAVING count() > 1)
GROUP BY idempotency_key
FORMAT Null"

    # D2 = bản local hiện tại của job Spark (so trực tiếp chuỗi idempotency_key, không hash)
    run_q "p_dedup_d2_spark_rawkey_r$r" "
SELECT $RAW_P_COLS FROM raw_product_snapshot
WHERE idempotency_key NOT IN (SELECT h FROM (SELECT idempotency_key AS h FROM raw_product_snapshot) GROUP BY h HAVING count() > 1)
UNION ALL
SELECT idempotency_key, $RAW_P_ANY FROM raw_product_snapshot
WHERE idempotency_key IN (SELECT h FROM (SELECT idempotency_key AS h FROM raw_product_snapshot) GROUP BY h HAVING count() > 1)
GROUP BY idempotency_key
FORMAT Null"

    # D3 = cách loader SQL dùng: tập hash trùng tính 1 lần vào bảng Set
    run_q "p_dedup_d3_set_r$r" "
DROP TABLE IF EXISTS bronze_bench__dup_hash;
CREATE TABLE bronze_bench__dup_hash ENGINE = Set AS
SELECT cityHash64(idempotency_key) AS h FROM raw_product_snapshot GROUP BY h HAVING count() > 1;
SELECT $RAW_P_COLS FROM raw_product_snapshot WHERE cityHash64(idempotency_key) NOT IN bronze_bench__dup_hash
UNION ALL
SELECT idempotency_key, $RAW_P_ANY FROM raw_product_snapshot WHERE cityHash64(idempotency_key) IN bronze_bench__dup_hash
GROUP BY idempotency_key
FORMAT Null;
DROP TABLE bronze_bench__dup_hash;"

    # D4 = LIMIT 1 BY (cách viết ngắn nhất, giữ cả tập 10 triệu key trong bộ nhớ)
    run_q "p_dedup_d4_limit_by_r$r" "SELECT $RAW_P_COLS FROM raw_product_snapshot LIMIT 1 BY idempotency_key FORMAT Null"

    # D5 = GROUP BY toàn bộ (tương đương dropDuplicates của Spark), cho spill từ 300 MB như run_test_pipeline.sh
    run_q "p_dedup_d5_group_by_r$r" "SELECT idempotency_key, $RAW_P_ANY FROM raw_product_snapshot GROUP BY idempotency_key FORMAT Null" \
        --max_bytes_before_external_group_by=300000000
done
fi

# ---------------------------------------------------------------- 2. product: loader đầy đủ
if want loader_null; then
echo "== [2a] product: loader -> ENGINE=Null (không ghi đĩa)"
for r in $(seq 1 "$RUNS"); do
    run_loader "p_loader_null_r$r" product sqlnull
done
fi
if want loader_mt; then
echo "== [2b] product: loader -> MergeTree"
for r in $(seq 1 "$RUNS"); do
    qs "TRUNCATE TABLE bronze_product_snapshot__sqlbench"
    [ "$r" = "$RUNS" ] && P_LAST_START=$(qs "SELECT toString(now())")
    run_loader "p_loader_mt_r$r" product sqlbench
done
wait_merges bronze_product_snapshot__sqlbench
P_LAST_END=$(qs "SELECT toString(now())")
qs "SELECT count() FROM system.parts WHERE active AND database = currentDatabase() AND table = 'bronze_product_snapshot__sqlbench'" \
    | sed 's/^/product_parts_after_merge=/' | tee -a "$ENV_FILE"
qs "SYSTEM FLUSH LOGS"
qs "SELECT event_type, count() AS n, sum(rows) AS rows, round(sum(duration_ms) / 1000, 1) AS sec,
           formatReadableSize(max(peak_memory_usage)) AS max_mem, formatReadableSize(sum(size_in_bytes)) AS bytes
    FROM system.part_log
    WHERE database = currentDatabase() AND table = 'bronze_product_snapshot__sqlbench'
      AND event_time BETWEEN '$P_LAST_START' AND '$P_LAST_END' AND event_type IN ('NewPart', 'MergeParts')
    GROUP BY event_type FORMAT CSVWithNames" | tee "$OUT_DIR/${RUN_ID}_product_part_log.csv"
fi

# ---------------------------------------------------------------- 3. product: thử max_insert_threads = 2 (1 lần)
if want threads; then
echo "== [3] product: loader -> MergeTree với max_insert_threads=2"
qs "TRUNCATE TABLE bronze_product_snapshot__sqlbench"
run_loader p_loader_mt_insert_threads2 product sqlbench --max_insert_threads=2
wait_merges bronze_product_snapshot__sqlbench
fi

# ---------------------------------------------------------------- 4. product: chi phí từng hàm (FORMAT Null)
if want fn; then
echo "== [4] product: chi phí từng cột / hàm chuẩn hoá"
P_FN=(
    "idempotency_key|lowerUTF8(idempotency_key)"
    "url_id|ifNull(toInt32OrNull(lowerUTF8(url_id)), 0)"
    "title|ifNull(bronze_normalize_title(title), '')"
    "brand|trimBoth(brand)"
    "brand_normalized:brand|bronze_normalize_brand(brand)"
    "price|ifNull(bronze_normalize_price(price), 0)"
    "discount|bronze_normalize_discount(discount)"
    "sell_price|ifNull(bronze_normalize_price(sell_price), 0)"
    "sold|bronze_normalize_sold(sold)"
    "product_rate|bronze_normalize_rating(product_rate)"
    "product_rate_cnt|bronze_normalize_rating_count(product_rate_cnt)"
    "category_tree|lowerUTF8(category_tree)"
    "brand_origin|lowerUTF8(brand_origin)"
    "made_in|lowerUTF8(made_in)"
    "warranty|bronze_normalize_warranty(warranty)"
    "description|lowerUTF8(description)"
    "seller|lowerUTF8(seller)"
    "seller_rate|bronze_normalize_rating(seller_rate)"
    "seller_rate_cnt|bronze_normalize_rating_count(seller_rate_cnt)"
    "additional_info|lowerUTF8(additional_info)"
    "observed_at|ifNull(parseDateTimeBestEffortOrNull(observed_at, 'UTC'), toDateTime(0, 'UTC'))"
)
for r in $(seq 1 "$REPS"); do
    declare -A seen=()
    for item in "${P_FN[@]}"; do
        name=${item%%|*}; expr=${item#*|}
        out=${name%%:*}; col=${name#*:}
        if [ -z "${seen[$col]:-}" ]; then
            run_q "p_col_${col}_r$r" "SELECT $col FROM raw_product_snapshot FORMAT Null"
            seen[$col]=1
        fi
        run_q "p_fn_${out}__${col}_r$r" "SELECT $expr FROM raw_product_snapshot FORMAT Null"
    done
    unset seen
done
fi

# ---------------------------------------------------------------- 5. review
if want review; then
echo "== [5] review: quét, loại trùng, loader, chi phí từng hàm"
run_q r_warmup "SELECT $RAW_R_COLS FROM raw_user_review FORMAT Null"
for r in $(seq 1 "$REPS"); do
    run_q "r_scan_r$r" "SELECT $RAW_R_COLS FROM raw_user_review FORMAT Null"
    run_q "r_dedup_limit_by_r$r" "SELECT $RAW_R_COLS FROM raw_user_review LIMIT 1 BY lowerUTF8(idempotency_key) FORMAT Null"
    run_q "r_dedup_group_by_r$r" "SELECT idempotency_key, $RAW_R_ANY FROM raw_user_review GROUP BY idempotency_key FORMAT Null"
done
for r in $(seq 1 "$RUNS"); do
    run_loader "r_loader_null_r$r" review sqlnull
done
for r in $(seq 1 "$RUNS"); do
    qs "TRUNCATE TABLE bronze_user_review__sqlbench"
    run_loader "r_loader_mt_r$r" review sqlbench
done
R_FN=(
    "idempotency_key|lowerUTF8(idempotency_key)"
    "url_id|ifNull(toInt32OrNull(lowerUTF8(url_id)), 0)"
    "user_name|lowerUTF8(user_name)"
    "joined_duration|ifNull(bronze_double_to_int32(toFloat32(bronze_to_hours(joined_duration))), 0)"
    "reviewed|bronze_parse_count(reviewed)"
    "thank_received|bronze_parse_count(thank_received)"
    "star_score|toFloat32(bronze_parse_star_score(star_score))"
    "status|lowerUTF8(status)"
    "comment|bronze_clean_comment(comment)"
    "images_urls|lowerUTF8(images_urls)"
    "rated_at|ifNull(toFloat32(bronze_to_hours(rated_at)), 0)"
    "use_time|ifNull(toFloat32(bronze_to_hours(use_time)), 0)"
    "prod_properties|ifNull(bronze_clean_prod_properties(prod_properties), '')"
    "observed_at|ifNull(parseDateTimeBestEffortOrNull(observed_at, 'UTC'), toDateTime(0, 'UTC'))"
)
for r in $(seq 1 "$REPS"); do
    for item in "${R_FN[@]}"; do
        col=${item%%|*}; expr=${item#*|}
        run_q "r_col_${col}_r$r" "SELECT $col FROM raw_user_review FORMAT Null"
        run_q "r_fn_${col}__${col}_r$r" "SELECT $expr FROM raw_user_review FORMAT Null"
    done
done
fi

# ---------------------------------------------------------------- 6. so kết quả với Spark
if want compare; then
echo "== [6] so bronze_*__sqlbench với bronze_* (bản Spark)"
qs "TRUNCATE TABLE bronze_product_snapshot__sqlbench"
qs "TRUNCATE TABLE bronze_user_review__sqlbench"
run_loader p_loader_for_compare product sqlbench
run_loader r_loader_for_compare review sqlbench
q compare < "$HERE/compare_with_spark.sql" | tee "$OUT_DIR/${RUN_ID}_compare.txt"
fi

# ---------------------------------------------------------------- dọn dẹp
if [ "${KEEP_TABLES:-0}" != 1 ]; then
    for t in bronze_product_snapshot bronze_user_review; do
        qs "DROP TABLE IF EXISTS ${t}__sqlbench"
        qs "DROP TABLE IF EXISTS ${t}__sqlnull"
    done
fi
fi   # ---- hết phần đo

# ---------------------------------------------------------------- 7. xuất số đo
echo "== [7] xuất số đo từ system.query_log"
qs "SYSTEM FLUSH LOGS"
qs "SELECT splitByChar(':', log_comment)[3] AS label, type, query_kind,
           round(query_duration_ms / 1000, 3) AS sec,
           round(ProfileEvents['UserTimeMicroseconds'] / 1e6, 3) AS user_cpu_s,
           round(ProfileEvents['SystemTimeMicroseconds'] / 1e6, 3) AS sys_cpu_s,
           read_rows, read_bytes, written_rows, written_bytes, result_rows, memory_usage AS peak_memory_bytes,
           ProfileEvents['ExternalProcessingCompressedBytesTotal'] AS spill_compressed_bytes,
           ProfileEvents['MergeTreeDataWriterBlocks'] AS parts_written, peak_threads_usage,
           exception_code, left(replaceRegexpAll(query, '\\\\s+', ' '), 120) AS query_head
    FROM system.query_log
    WHERE log_comment LIKE 'bronze_sql_bench:$RUN_ID:%' AND type != 'QueryStart'
    ORDER BY event_time_microseconds
    FORMAT CSVWithNames" > "$OUT_DIR/${RUN_ID}_queries.csv"

# Tổng hợp: 1 lần chạy = tổng các câu lệnh cùng nhãn (loader có DROP / CREATE Set / INSERT / DROP) ;
# hậu tố _rN là số lần lặp -> gộp thành min / median / max
qs "WITH per_run AS (
        SELECT splitByChar(':', log_comment)[3] AS label,
               sum(query_duration_ms) / 1000 AS sec,
               sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6 AS cpu_s,
               max(memory_usage) AS mem, sum(ProfileEvents['ExternalProcessingCompressedBytesTotal']) AS spill,
               sum(read_rows) AS rrows, sum(written_rows) AS wrows, max(exception_code) AS err
        FROM system.query_log
        WHERE log_comment LIKE 'bronze_sql_bench:$RUN_ID:%' AND type != 'QueryStart'
        GROUP BY label
    )
    SELECT replaceRegexpOne(label, '_r[0-9]+\$', '') AS name, count() AS n_runs,
           round(min(sec), 2) AS sec_min, round(median(sec), 2) AS sec_median, round(max(sec), 2) AS sec_max,
           round(median(cpu_s), 2) AS cpu_s_median, formatReadableSize(max(mem)) AS peak_mem,
           formatReadableSize(max(spill)) AS spill, max(rrows) AS read_rows, max(wrows) AS written_rows, max(err) AS error_code
    FROM per_run
    GROUP BY name
    ORDER BY name
    FORMAT CSVWithNames" > "$OUT_DIR/${RUN_ID}_summary.csv"

# Chi phí riêng của từng hàm = CPU(câu có hàm) - CPU(chỉ đọc cột), lấy min trên các lần lặp
qs "WITH m AS (
        SELECT replaceRegexpOne(splitByChar(':', log_comment)[3], '_r[0-9]+\$', '') AS base,
               min(query_duration_ms) / 1000 AS sec,
               min(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']) / 1e6 AS cpu_s
        FROM system.query_log
        WHERE log_comment LIKE 'bronze_sql_bench:$RUN_ID:%' AND type = 'QueryFinish'
          AND match(splitByChar(':', log_comment)[3], '^[pr]_(fn|col)_')
        GROUP BY base
    )
    SELECT if(substring(f.base, 1, 1) = 'p', 'product', 'review') AS tbl,
           extract(f.base, '_fn_(.*)__') AS output_column,
           extract(f.base, '__(.*)\$') AS raw_column,
           round(c.sec, 3) AS read_only_sec, round(f.sec, 3) AS with_fn_sec,
           round(f.cpu_s - c.cpu_s, 3) AS fn_cpu_s
    FROM m AS f
    INNER JOIN m AS c ON c.base = concat(substring(f.base, 1, 1), '_col_', extract(f.base, '__(.*)\$'))
    WHERE match(f.base, '^[pr]_fn_')
    ORDER BY tbl, fn_cpu_s DESC
    FORMAT CSVWithNames" > "$OUT_DIR/${RUN_ID}_function_cost.csv"

echo "== xong. Kết quả:"
ls -1 "$OUT_DIR"/"${RUN_ID}"_*
echo
column -s, -t < "$OUT_DIR/${RUN_ID}_summary.csv" 2>/dev/null || cat "$OUT_DIR/${RUN_ID}_summary.csv"
echo
column -s, -t < "$OUT_DIR/${RUN_ID}_function_cost.csv" 2>/dev/null || cat "$OUT_DIR/${RUN_ID}_function_cost.csv"
