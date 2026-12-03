#!/usr/bin/env bash
# Chạy toàn bộ pipeline cho 1 mức, từ database bench rỗng:
#   bash benchmark/scripts/30_run_level.sh 1M                       # mọi stage
#   bash benchmark/scripts/30_run_level.sh 1M silver gold           # chỉ vài stage
#   RUN=r2 bash benchmark/scripts/30_run_level.sh 1M                # lượt đo khác (thư mục riêng)
# Stage: setup raw bronze_spark bronze_sql silver gold mart serve dq
# Mỗi stage xong ghi level_<L>/<stage>/DONE -> chạy lại sẽ bỏ qua ; stage dở dang bị xóa kết quả và chạy lại từ đầu.
# Ngay sau mỗi stage: xuất system.query_log / part_log của stage (TTL 7 ngày) -> CSV.
source "$(dirname "$0")/lib.sh"
L="${1:?mức: 1M|3M|5M|7M|10M}"; shift
STAGES="${*:-setup raw bronze_spark bronze_sql silver gold mart serve}"
RUN="${RUN:-r1}"
LD="$BENCH_DIR/level_$L"
SPARK_JOB_DIR=/opt/spark/work-dir/spark_job/benchmark
CK_DIR=/opt/spark/checkpoints/bench                                             # dùng chung master + 2 worker
SPARK_MDIR="/opt/spark/metrics/bench/$RUN/$L"                                   # trong spark_master
HOST_MDIR="$REPO_DIR/docker_mount/spark_standalone/spark_master/metrics/bench/$RUN/$L"   # cùng thư mục, phía host
SRC="$REPO_DIR/src"
mkdir -p "$LD" "$HOST_MDIR"

source "$(dirname "$0")/lib_stage.sh"   # sampler, export_ch_logs, run_stage, bronze_fingerprint

# ---------------------------------------------------------------- các stage
s_setup() {
  chq0 "DROP DATABASE IF EXISTS $BENCH_DB SYNC"
  chq0 "CREATE DATABASE $BENCH_DB"
  for f in raw_ddl bronze_ddl silver_ddl gold_ddl mart_ddl; do chf "$SRC/sql_script/clickhouse/ddl/$f.sql" setup; done
  chq "ALTER TABLE silver_product ADD COLUMN IF NOT EXISTS url_id Int64 AFTER product_sk"
  chq "ALTER TABLE silver_snapshot ADD COLUMN IF NOT EXISTS url_id Int64 AFTER product_sk"
  chf "$SRC/python/ETL/b_bronze/sql/bronze_udf.sql" setup          # UDF toàn server, cùng bản đang dùng
  cp "$BENCH_DIR/$DATA_DIR/kafka_levels.json" "$HOST_MDIR/../../kafka_levels.json"
  # checkpoint cũ của lượt này (nếu chạy lại mức): thư mục dùng chung của master + 2 worker
  # (docker_mount/spark_standalone/spark_master/checkpoints/bench trên host), xóa 1 lần qua master là đủ
  docker exec "$SPARK_CONTAINER" rm -rf "$CK_DIR/${RUN}_${L}_raw_product_ck" "$CK_DIR/${RUN}_${L}_raw_review_ck" 2>/dev/null || true
  chq "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name" | tr '\n' ' '
}
s_raw() {
  chq "TRUNCATE TABLE raw_product_snapshot"; chq "TRUNCATE TABLE raw_user_review"
  # raw làm lại từ đầu -> checkpoint cũng phải mới (lần chạy hỏng có thể để lại offsets chưa commit)
  docker exec "$SPARK_CONTAINER" rm -rf "$CK_DIR/${RUN}_${L}_raw_product_ck" "$CK_DIR/${RUN}_${L}_raw_review_ck" 2>/dev/null || true
  for k in product review; do
    spark_job "raw_${k}_${RUN}_${L}" load_raw_bench.py --kind "$k" --level "$L" \
      --levels-json /opt/spark/metrics/bench/kafka_levels.json --db "$BENCH_DB" --run "$RUN" \
      --metrics "$SPARK_MDIR" --max-offsets "$( [ $k = product ] && echo "$MAX_OFFSETS_PRODUCT" || echo "$MAX_OFFSETS_REVIEW")" \
      --checkpoint-root "file://$CK_DIR"
  done
  chq "SELECT 'raw_product_snapshot', count(), uniqExact(idempotency_key) FROM raw_product_snapshot
       UNION ALL SELECT 'raw_user_review', count(), uniqExact(idempotency_key) FROM raw_user_review FORMAT TSV"
}
s_bronze_spark() {
  chq "TRUNCATE TABLE bronze_product_snapshot"; chq "TRUNCATE TABLE bronze_user_review"
  for k in product review; do
    spark_job "bronze_${k}_${RUN}_${L}" load_bronze_bench.py --kind "$k" --db "$BENCH_DB" --metrics "$SPARK_MDIR"
  done
  { bronze_fingerprint bronze_product_snapshot; bronze_fingerprint bronze_user_review; } | tee "$LD/bronze_spark/fingerprint.tsv"
}
s_bronze_sql() {
  for i in $(seq 1 "$SQL_RUNS"); do
    for k in product review; do
      local t; t=$([ $k = product ] && echo bronze_product_snapshot || echo bronze_user_review)
      chq "TRUNCATE TABLE $t"
      local s; s=$(date +%s%3N)
      chf "$SRC/python/ETL/b_bronze/sql/load_bronze_${k}_snapshot.sql" "bronze_sql"
      echo "$i,$k,$(( $(date +%s%3N) - s ))" >> "$LD/bronze_sql/runs.csv"
    done
  done
  { bronze_fingerprint bronze_product_snapshot; bronze_fingerprint bronze_user_review; } | tee "$LD/bronze_sql/fingerprint.tsv"
  if [ -f "$LD/bronze_spark/fingerprint.tsv" ]; then
    if diff -q "$LD/bronze_spark/fingerprint.tsv" "$LD/bronze_sql/fingerprint.tsv" >/dev/null; then
      echo "PARITY OK" | tee "$LD/bronze_sql/parity.txt"
    else
      echo "PARITY KHÁC" | tee "$LD/bronze_sql/parity.txt"; diff "$LD/bronze_spark/fingerprint.tsv" "$LD/bronze_sql/fingerprint.tsv" || true
    fi
  fi
}
s_silver() {
  # loader silver append toàn bộ -> làm sạch trước (giống run_test_pipeline.sh)
  for t in silver_category silver_brand silver_seller silver_product silver_snapshot; do chq "TRUNCATE TABLE $t"; done
  for f in category brand seller product product_snapshot; do
    local s; s=$(date +%s%3N)
    chf "$SRC/python/ETL/c_silver/load_silver_$f.sql" silver
    echo "load_silver_$f,$(( $(date +%s%3N) - s ))" >> "$LD/silver/files.csv"
  done
  # entity resolution brand / seller (MinHash LSH), chạy sau load_silver_brand / seller ; gold không phụ thuộc
  local s; s=$(date +%s%3N)
  chf "$SRC/python/ETL/c_silver/entity_resolution/load_silver_name_alias.sql" silver
  echo "load_silver_name_alias,$(( $(date +%s%3N) - s ))" >> "$LD/silver/files.csv"
}
s_layer_dir() {   # gold / mart: chạy mọi file theo thứ tự tên
  local st="$1" dir="$2"
  for f in "$dir"/[0-9]*.sql; do
    local s; s=$(date +%s%3N)
    chf "$f" "$st"
    echo "$(basename "$f" .sql),$(( $(date +%s%3N) - s ))" >> "$LD/$st/files.csv"
  done
}
s_gold() {
  for t in $(chq "SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE 'gold_%' AND engine LIKE '%MergeTree'"); do
    chq "TRUNCATE TABLE $t"
  done
  s_layer_dir gold "$SRC/python/ETL/d_gold"
}
s_mart() { s_layer_dir mart "$SRC/python/ETL/e_mart"; }
s_serve() {
  docker start streamlit_dashboard >/dev/null
  sleep 5
  local rc=0
  docker exec -i -e CLICKHOUSE_DB="$BENCH_DB" -e BENCH_REPEAT=3 -w /app streamlit_dashboard python - \
    < "$BENCH_DIR/scripts/py/run_dashboard_queries.py" > "$LD/serve/queries.csv" || rc=$?
  docker stop streamlit_dashboard >/dev/null          # luôn tắt lại, kể cả khi lỗi (đỡ ~300 MB RAM khi đo)
  tail -5 "$LD/serve/queries.csv"
  echo "truy vấn lỗi: $(awk -F, 'NR > 1 && $NF != "" {n++} END {print n + 0}' "$LD/serve/queries.csv")"
  return "$rc"
}
s_dq() {
  CLICKHOUSE_DB="$BENCH_DB" LOG_DIR="$LD/dq" bash "$SRC/sql_script/clickhouse/data_quality/run_dq.sh" all
}

cd "$BENCH_DIR"
[ -f "$DATA_DIR/kafka_levels.json" ] || { log "chưa có $DATA_DIR/kafka_levels.json — chạy 20_load_kafka.sh trước"; exit 1; }
for st in $STAGES; do
  case "$st" in
    setup) run_stage setup s_setup ;;
    raw) run_stage raw s_raw ;;
    bronze_spark) run_stage bronze_spark s_bronze_spark ;;
    bronze_sql) run_stage bronze_sql s_bronze_sql ;;
    silver) run_stage silver s_silver ;;
    gold) run_stage gold s_gold ;;
    mart) run_stage mart s_mart ;;
    serve) run_stage serve s_serve ;;
    dq) run_stage dq s_dq ;;
    *) log "stage không biết: $st"; exit 2 ;;
  esac
done
log "[$L] xong các stage: $STAGES"
