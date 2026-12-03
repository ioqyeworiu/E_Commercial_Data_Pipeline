#!/usr/bin/env bash
# Kiểm thử idempotency khi Spark đọc lại Kafka (yêu cầu 1.4): raw nhận bản trùng (at-least-once),
# bronze loại hết theo idempotency_key -> 0 bản trùng.
#   bash benchmark/scripts/40_idempotency_test.sh [1M]
# Dùng DB riêng bench_idem + checkpoint idemA_* / idemB_* -> không đụng bench_warehouse hay các mức đã đo.
# Kết quả: benchmark/idempotency/{counts.tsv,RESULT.md,*.log}
export BENCH_DB=bench_idem
source "$(dirname "$0")/lib.sh"
L="${1:-1M}"; RUN=idem
OUT="$BENCH_DIR/idempotency"; mkdir -p "$OUT"
SPARK_MDIR="/opt/spark/metrics/bench/$RUN/$L"
HOST_MDIR="$REPO_DIR/docker_mount/spark_standalone/spark_master/metrics/bench/$RUN/$L"
HOST_CK="$REPO_DIR/docker_mount/spark_standalone/spark_master/checkpoints/bench"
CK_DIR=/opt/spark/checkpoints/bench
SRC="$REPO_DIR/src"
mkdir -p "$HOST_MDIR"
cd "$BENCH_DIR"
[ -f "$DATA_DIR/kafka_levels.json" ] || { log "chưa có kafka_levels.json"; exit 1; }
CRASH_BATCH="${CRASH_BATCH:-2}"

counts() {   # <bước> : số dòng / số khóa khác nhau / bản trùng của raw + bronze
  local step="$1"
  chq "SELECT '$step', t, c, u, c - u FROM (
         SELECT 'raw_product_snapshot' t, count() c, uniqExact(idempotency_key) u FROM raw_product_snapshot UNION ALL
         SELECT 'raw_user_review', count(), uniqExact(idempotency_key) FROM raw_user_review UNION ALL
         SELECT 'bronze_product_snapshot', count(), uniqExact(idempotency_key) FROM bronze_product_snapshot UNION ALL
         SELECT 'bronze_user_review', count(), uniqExact(idempotency_key) FROM bronze_user_review)
       ORDER BY t FORMAT TSV" | tee -a "$OUT/counts.tsv"
}
raw() {   # <tên job> <kind> <run> <level> [tham số thêm]
  local name="$1" kind="$2" run="$3" lvl="$4"; shift 4
  spark_job "$name" load_raw_bench.py --kind "$kind" --level "$lvl" \
    --levels-json /opt/spark/metrics/bench/kafka_levels.json --db "$BENCH_DB" --run "$run" \
    --metrics "$SPARK_MDIR/$name" --checkpoint-root "file://$CK_DIR" \
    --max-offsets "$( [ "$kind" = product ] && echo "$MAX_OFFSETS_PRODUCT" || echo "$MAX_OFFSETS_REVIEW")" "$@"
}
bronze_sql() {
  for k in product review; do
    local t; t=$([ $k = product ] && echo bronze_product_snapshot || echo bronze_user_review)
    chq "TRUNCATE TABLE $t"
    chf "$SRC/python/ETL/b_bronze/sql/load_bronze_${k}_snapshot.sql" idem_bronze >/dev/null
  done
}
ck_state() {   # batch cuối có offsets / commits trong checkpoint
  local d="$HOST_CK/$1"
  echo "offsets=$(ls "$d/offsets" 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1) commits=$(ls "$d/commits" 2>/dev/null | grep -E '^[0-9]+$' | sort -n | tail -1)"
}

log "setup DB $BENCH_DB"
chq0 "DROP DATABASE IF EXISTS $BENCH_DB SYNC"; chq0 "CREATE DATABASE $BENCH_DB"
for f in raw_ddl bronze_ddl; do chf "$SRC/sql_script/clickhouse/ddl/$f.sql" idem_setup >/dev/null; done
chf "$SRC/python/ETL/b_bronze/sql/bronze_udf.sql" idem_setup >/dev/null
cp "$BENCH_DIR/$DATA_DIR/kafka_levels.json" "$HOST_MDIR/../../kafka_levels.json"
docker exec "$SPARK_CONTAINER" sh -c "rm -rf $CK_DIR/idemA_* $CK_DIR/idemB_*" || true
docker exec "$SPARK_CONTAINER" sh -c "rm -rf $SPARK_MDIR/*" || true
printf 'step\ttable\trows\tdistinct_keys\tduplicates\n' > "$OUT/counts.tsv"

log "A1: raw sản phẩm $L, driver chết ngay sau khi ghi batch $CRASH_BATCH (trước commit)"
rc=0; raw raw_product_A1_crash product idemA "$L" --fail-after-batch "$CRASH_BATCH" || rc=$?
A1_CK=$(ck_state "idemA_${L}_raw_product_ck"); log "  exit $rc ; checkpoint: $A1_CK"
counts A1_crash
log "A2: chạy lại CÙNG checkpoint -> Spark xử lý lại batch $CRASH_BATCH (chưa có commit)"
raw raw_product_A2_resume product idemA "$L"
A2_CK=$(ck_state "idemA_${L}_raw_product_ck")
counts A2_resume
log "B: xóa checkpoint (lượt idemB mới) rồi đọc lại 100k message đầu của topic sản phẩm"
raw raw_product_B_reread product idemB 100k
counts B_reread
log "C: review $L đọc 2 lần (2 checkpoint khác nhau) -> mọi review vào raw 2 lần"
raw raw_review_C1 review idemA "$L"
raw raw_review_C2_reread review idemB "$L"
counts C_reread
log "bronze (loader SQL) từ raw có bản trùng"
bronze_sql
counts bronze

# ---- tóm tắt
bench_run python scripts/py/idem_report.py --out idempotency --level "$L" --crash-batch "$CRASH_BATCH" \
  --a1-ck "$A1_CK" --a2-ck "$A2_CK"
log "xong: benchmark/idempotency/RESULT.md"
