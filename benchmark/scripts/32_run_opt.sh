#!/usr/bin/env bash
# Thử các cách tăng tốc loader Spark (lượt o1) cho 1 mức, trong DB riêng bench_opt (chỉ có raw + bronze;
# bench_warehouse và kết quả r1 không bị đụng tới).
#   bash benchmark/scripts/32_run_opt.sh 1M setup raw_RA bronze_B12
#   KINDS=product bash benchmark/scripts/32_run_opt.sh 1M raw_R3          # chỉ sản phẩm (phần tách tác động ở 1M)
# Biến thể raw (jobs/load_raw_bench.py), mỗi biến thể chạy từ bảng raw rỗng + checkpoint mới:
#   R0  như r1: maxOffsets 100k / 50k, dedup RocksDB      R3  maxOffsets 300k / 150k            (cách 3)
#   R4  + RocksDB changelog checkpointing (cách 4)       R5  bỏ dropDuplicates                  (cách 5)
#   R5p bỏ dedup + minPartitions 6                       RA  cách 3 + 4 (vẫn dedup)   RB  cách 3 + 5 + minPartitions 6
# Biến thể bronze (jobs/load_bronze_bench.py), đọc raw đã loại trùng (giống r1):
#   B0  như r1   B1  batchsize 20000 (cách 1)   B2  đọc 2 partition (cách 2)   B12  cách 1 + 2
# Mỗi stage: level_<L>/opt/<stage>/ (timing, query_log, part_log, resources, checks / parity) ;
# Spark: docker_mount/spark_standalone/spark_master/metrics/bench/o1/<L>/<biến thể>/ + eventlog_*.
# Kiểm tra đúng đắn ngay trong stage (sai -> stage lỗi, dừng): raw đếm khớp r1 ; bronze fingerprint TRÙNG r1.
export BENCH_DB=bench_opt
# Từ 01/12 ClickHouse thỉnh thoảng lỗi INSERT 'in rename: Permission denied' (bind mount ; 29/11: 0 / 28.842 INSERT).
# Mỗi lỗi làm Spark chạy lại cả task ; mặc định 4 lần hỏng là hủy job -> nới lên 8 cho lượt o1 (chỉ có tác dụng khi lỗi).
export SPARK_EXTRA_CONF="${SPARK_EXTRA_CONF:---conf spark.task.maxFailures=8}"
source "$(dirname "$0")/lib.sh"
L="${1:?mức: 1M|3M|5M|7M|10M}"; shift
STAGES="${*:?stage: setup raw_<R0|R3|R4|R5|R5p|RA|RB> bronze_<B0|B1|B2|B12>}"
RUN=o1
KINDS="${KINDS:-product review}"
OPT_MAX_PRODUCT="${OPT_MAX_PRODUCT:-300000}"
OPT_MAX_REVIEW="${OPT_MAX_REVIEW:-150000}"
# bronze: 20000 dòng / INSERT. 50000 không dùng được: driver ClickHouse JDBC 0.8.3 dựng cả batch thành 1 chuỗi SQL trong
# heap executor 500m -> OutOfMemoryError (đã gặp ở raw_R3 02/12 với INSERT 50k dòng)
OPT_BATCHSIZE="${OPT_BATCHSIZE:-20000}"
# raw (biến thể tối ưu): giữ mỗi INSERT <= 25k dòng như r1 (r1: 100k / 4 task = 25k < batchsize 50000)
OPT_RAW_JDBC_BATCH="${OPT_RAW_JDBC_BATCH:-25000}"
OPT_PARTITIONS="${OPT_PARTITIONS:-2}"
OPT_MIN_PARTITIONS="${OPT_MIN_PARTITIONS:-6}"
LD="$BENCH_DIR/level_$L/opt"
R1="$BENCH_DIR/level_$L"                                                        # kết quả r1 để đối chiếu
SPARK_JOB_DIR=/opt/spark/work-dir/spark_job/benchmark
CK_DIR=/opt/spark/checkpoints/bench                                             # dùng chung master + 2 worker
HOST_CK="$REPO_DIR/docker_mount/spark_standalone/spark_master/checkpoints/bench"
SPARK_MDIR="/opt/spark/metrics/bench/$RUN/$L"
HOST_MDIR="$REPO_DIR/docker_mount/spark_standalone/spark_master/metrics/bench/$RUN/$L"
SRC="$REPO_DIR/src"
mkdir -p "$LD" "$HOST_MDIR"
source "$(dirname "$0")/lib_stage.sh"   # sampler, export_ch_logs, run_stage, bronze_fingerprint

raw_table() { [ "$1" = product ] && echo raw_product_snapshot || echo raw_user_review; }
bronze_table() { [ "$1" = product ] && echo bronze_product_snapshot || echo bronze_user_review; }
r1_raw_count() { awk -F'\t' -v t="$1" '$1 == t {n = $2} END {print n}' "$R1/raw/stage.log"; }

raw_flags() {   # <biến thể> <kind>
  local v="$1" k="$2" base big
  base=$([ "$k" = product ] && echo "$MAX_OFFSETS_PRODUCT" || echo "$MAX_OFFSETS_REVIEW")
  big=$([ "$k" = product ] && echo "$OPT_MAX_PRODUCT" || echo "$OPT_MAX_REVIEW")
  case "$v" in
    R0|R0b) echo "--max-offsets $base" ;;
    R3)  echo "--max-offsets $big --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    R4)  echo "--max-offsets $base --changelog --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    R5)  echo "--max-offsets $base --no-dedup --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    R5p) echo "--max-offsets $base --no-dedup --min-partitions $OPT_MIN_PARTITIONS --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    RA)  echo "--max-offsets $big --changelog --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    RB)  echo "--max-offsets $big --no-dedup --min-partitions $OPT_MIN_PARTITIONS --jdbc-batchsize $OPT_RAW_JDBC_BATCH" ;;
    *)   echo "biến thể raw không biết: $v" >&2; return 2 ;;
  esac
}
bronze_flags() {
  case "$1" in
    B0)  echo "" ;;
    B1)  echo "--batchsize $OPT_BATCHSIZE" ;;
    B2)  echo "--partitions $OPT_PARTITIONS" ;;
    B12) echo "--batchsize $OPT_BATCHSIZE --partitions $OPT_PARTITIONS" ;;
    *)   echo "biến thể bronze không biết: $1" >&2; return 2 ;;
  esac
}

s_setup() {
  chq0 "DROP DATABASE IF EXISTS $BENCH_DB SYNC"
  chq0 "CREATE DATABASE $BENCH_DB"
  for f in raw_ddl bronze_ddl; do chf "$SRC/sql_script/clickhouse/ddl/$f.sql" setup; done
  cp "$BENCH_DIR/$DATA_DIR/kafka_levels.json" "$HOST_MDIR/../../kafka_levels.json"
  docker exec "$SPARK_CONTAINER" sh -c "rm -rf $CK_DIR/o1*_${L}_raw_*_ck" || true
  chq "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name" | tr '\n' ' '
}

# số INSERT vào <bảng> bị lỗi giữa chừng từ thời điểm <ts> (giờ server). Trên bind mount Windows, ClickHouse đôi khi
# báo 'in rename: Permission denied' khi đổi tên part tạm (memory clickhouse-bindmount-rename-error ; 29/11: 0 lỗi /
# 29.087 INSERT, từ 01/12 có lỗi). Spark chạy lại task -> các INSERT đã thành công của task bị gửi lại -> dòng lặp.
failed_inserts() {
  chq0 "SYSTEM FLUSH LOGS" >/dev/null
  chq0 "SELECT count() FROM system.query_log WHERE event_time >= '$2' AND type = 'ExceptionWhileProcessing'
        AND query_kind = 'Insert' AND has(tables, '$BENCH_DB.$1')"
}

s_raw_variant() {
  local v="$1" d="$LD/raw_$1"
  echo "$KINDS" > "$d/kinds.txt"
  chq "TRUNCATE TABLE raw_product_snapshot"; chq "TRUNCATE TABLE raw_user_review"
  printf 'variant\ttable\trows\tdistinct_keys\texpected_rows\tr1_rows\tok\tfailed_inserts\n' > "$d/checks.tsv"
  printf 'variant\tkind\tcheckpoint_kb\n' > "$d/ck_size.tsv"
  local k
  for k in $KINDS; do
    local ck="o1${v}_${L}_raw_${k}_ck" ts
    docker exec "$SPARK_CONTAINER" rm -rf "$CK_DIR/$ck" || true
    # số đo cũ của lần chạy hỏng trước (listener / sink ghi nối tiếp, event log mỗi lần một app mới) -> xóa
    docker exec "$SPARK_CONTAINER" rm -rf "$SPARK_MDIR/$v/raw_${k}_progress.jsonl" "$SPARK_MDIR/$v/raw_${k}_sink.csv" \
      "$SPARK_MDIR/$v/raw_${k}_summary.json" "$SPARK_MDIR/eventlog_raw_${k}_${RUN}_${L}_${v}" || true
    ts=$(chq0 "SELECT now()")
    # shellcheck disable=SC2046
    spark_job "raw_${k}_${RUN}_${L}_${v}" load_raw_bench.py --kind "$k" --level "$L" \
      --levels-json /opt/spark/metrics/bench/kafka_levels.json --db "$BENCH_DB" --run "o1$v" \
      --metrics "$SPARK_MDIR/$v" --checkpoint-root "file://$CK_DIR" $(raw_flags "$v" "$k")
    # dung lượng checkpoint rồi xóa ngay (10M có thể ~8 GB ; raw đã ghi xong, checkpoint không cần nữa)
    printf '%s\t%s\t%s\n' "$v" "$k" "$(du -sk "$HOST_CK/$ck" 2>/dev/null | cut -f1)" >> "$d/ck_size.tsv"
    docker exec "$SPARK_CONTAINER" rm -rf "$CK_DIR/$ck" || true
    # kiểm tra: dedup -> số dòng = r1 ; bỏ dedup -> số dòng = số message của mức ; luôn: số khóa khác nhau = r1.
    # Dòng thừa chỉ chấp nhận khi có INSERT lỗi giữa chừng (task chạy lại, at-least-once) -> OK_RETRY ; bronze loại trùng.
    local t c u r1 msgs exp ok fi_n
    t=$(raw_table "$k"); r1=$(r1_raw_count "$t")
    read -r c u < <(chq "SELECT count(), uniqExact(idempotency_key) FROM $t FORMAT TSV")
    msgs=$(grep -o '"level_messages": [0-9]*' "$HOST_MDIR/$v/raw_${k}_summary.json" | grep -o '[0-9]*$')
    case "$v" in R5|R5p|RB) exp="$msgs" ;; *) exp="$r1" ;; esac
    fi_n=$(failed_inserts "$t" "$ts")
    if [ -n "$r1" ] && [ "$u" = "$r1" ] && [ "$c" = "$exp" ]; then ok=OK
    elif [ -n "$r1" ] && [ "$u" = "$r1" ] && [ "$c" -gt "$exp" ] && [ "$fi_n" -gt 0 ]; then ok=OK_RETRY
    else ok=SAI; fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$v" "$t" "$c" "$u" "$exp" "$r1" "$ok" "$fi_n" | tee -a "$d/checks.tsv"
    [ "$ok" != SAI ] || { echo "KIỂM TRA RAW SAI: $t có $c dòng / $u khóa, cần $exp dòng / $r1 khóa ($fi_n INSERT lỗi)"; return 1; }
  done
}

bronze_fingerprint_distinct() {   # như bronze_fingerprint nhưng mỗi nội dung (bỏ ingested_at) chỉ tính 1 lần
  local t="$1" cols
  cols=$(chq "SELECT arrayStringConcat(groupArray(name), ', ') FROM (SELECT name FROM system.columns
              WHERE database = currentDatabase() AND table = '$t' AND name != 'ingested_at' ORDER BY position)")
  # gom theo (khóa, hash nội dung): cityHash64 của dòng có cột NULL là NULL -> DISTINCT trên riêng hash sẽ gộp nhầm
  # các dòng đó (lỗi gặp ở 10M: 4,6 triệu dòng hash NULL). sum() bỏ NULL giống bronze_fingerprint.
  chq "SELECT '$t', count(), sum(h) FROM (SELECT cityHash64(idempotency_key) AS k, cityHash64($cols) AS h FROM $t
       GROUP BY k, h) FORMAT TSV"
}

s_bronze_variant() {
  local v="$1" d="$LD/bronze_$1" k t c u r1 ts fi_n fp fpr fpd ok res=OK
  echo "$KINDS" > "$d/kinds.txt"
  # đầu vào: raw có đúng các khóa của r1 (có thể thừa dòng lặp do task raw chạy lại — bronze loại trùng)
  for k in $KINDS; do
    t=$(raw_table "$k"); r1=$(r1_raw_count "$t")
    read -r c u < <(chq "SELECT count(), uniqExact(idempotency_key) FROM $t FORMAT TSV")
    [ "$u" = "$r1" ] && [ "$c" -ge "$r1" ] || { echo "raw chưa sẵn: $t có $c dòng / $u khóa, cần $r1 khóa"; return 1; }
  done
  chq "TRUNCATE TABLE bronze_product_snapshot"; chq "TRUNCATE TABLE bronze_user_review"
  ts=$(chq0 "SELECT now()")
  for k in $KINDS; do
    docker exec "$SPARK_CONTAINER" rm -rf "$SPARK_MDIR/$v/bronze_spark_${k}_summary.json" \
      "$SPARK_MDIR/eventlog_bronze_${k}_${RUN}_${L}_${v}" || true
    # shellcheck disable=SC2046
    spark_job "bronze_${k}_${RUN}_${L}_${v}" load_bronze_bench.py --kind "$k" --db "$BENCH_DB" \
      --metrics "$SPARK_MDIR/$v" $(bronze_flags "$v")
  done
  # Ghi JDBC là at-least-once: INSERT lỗi tạm thời (rename trên bind mount) -> Spark chạy lại cả task -> các INSERT
  # đã xong của task bị gửi lại -> dòng lặp nguyên văn. Đúng đắn = nội dung trùng r1 ; dòng lặp được ghi lại (OK_RETRY).
  : > "$d/fingerprint.tsv"; : > "$d/fingerprint_r1.tsv"
  printf 'variant\ttable\trows\tdistinct_rows\tr1_rows\tok\tfailed_inserts\n' > "$d/checks.tsv"
  for k in $KINDS; do
    t=$(bronze_table "$k")
    fp=$(bronze_fingerprint "$t"); echo "$fp" | tee -a "$d/fingerprint.tsv"
    fpr=$(awk -F'\t' -v t="$t" '$1 == t' "$R1/bronze_spark/fingerprint.tsv"); echo "$fpr" >> "$d/fingerprint_r1.tsv"
    fi_n=$(failed_inserts "$t" "$ts")
    if [ "$fp" = "$fpr" ]; then ok=OK; fpd="$fp"
    else
      fpd=$(bronze_fingerprint_distinct "$t")
      if [ "$fpd" = "$fpr" ] && [ "$fi_n" -gt 0 ]; then ok=OK_RETRY; else ok=SAI; fi
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$v" "$t" "$(cut -f2 <<<"$fp")" "$(cut -f2 <<<"$fpd")" \
      "$(cut -f2 <<<"$fpr")" "$ok" "$fi_n" | tee -a "$d/checks.tsv"
    case "$ok" in SAI) res=SAI ;; OK_RETRY) [ "$res" = SAI ] || res=OK_RETRY ;; esac
  done
  case "$res" in
    OK) echo "PARITY OK (trùng fingerprint bronze của r1)" | tee "$d/parity.txt" ;;
    OK_RETRY) echo "PARITY OK* (nội dung trùng r1 sau khi bỏ dòng lặp do INSERT lỗi tạm thời)" | tee "$d/parity.txt" ;;
    *) echo "PARITY KHÁC" | tee "$d/parity.txt"; diff "$d/fingerprint_r1.tsv" "$d/fingerprint.tsv" || true; return 1 ;;
  esac
}

cd "$BENCH_DIR"
[ -f "$DATA_DIR/kafka_levels.json" ] || { log "chưa có $DATA_DIR/kafka_levels.json"; exit 1; }
[ -f "$R1/raw/DONE" ] && [ -f "$R1/bronze_spark/fingerprint.tsv" ] || { log "mức $L chưa có kết quả r1 để đối chiếu"; exit 1; }
for st in $STAGES; do
  case "$st" in
    setup) run_stage setup s_setup ;;
    raw_R0|raw_R0b|raw_R3|raw_R4|raw_R5|raw_R5p|raw_RA|raw_RB) run_stage "$st" s_raw_variant "${st#raw_}" ;;
    bronze_B0|bronze_B1|bronze_B2|bronze_B12) run_stage "$st" s_bronze_variant "${st#bronze_}" ;;
    *) log "stage không biết: $st"; exit 2 ;;
  esac
done
log "[$L] o1 xong: $STAGES"
