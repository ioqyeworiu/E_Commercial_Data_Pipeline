#!/usr/bin/env bash
# Hàm dùng chung cho các script benchmark. Dùng: source "$(dirname "$0")/lib.sh"
set -euo pipefail
export MSYS_NO_PATHCONV=1
# pwd -W (Git Bash) -> 'E:/...' : vừa dùng được trong bash vừa đúng với docker khi MSYS_NO_PATHCONV=1
BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && (pwd -W 2>/dev/null || pwd))"
REPO_DIR="$(cd "$BENCH_DIR/.." && (pwd -W 2>/dev/null || pwd))"
# shellcheck disable=SC1091
source "$BENCH_DIR/bench.env"
COMPOSE=(docker compose -f "$BENCH_DIR/docker/bench-compose.yml")

log() { echo "$(date '+%H:%M:%S') $*"; }

# chạy lệnh trong container bench-tools (cwd = /repo/benchmark)
bench_run() { "${COMPOSE[@]}" run --rm bench "$@"; }

# chạy tách rời: bench_detach <tên> <lệnh shell> ; ghi <tên>.log và <tên>.exit vào $DATA_DIR
bench_detach() {
  local name="$1"; shift
  docker rm -f "$name" >/dev/null 2>&1 || true
  "${COMPOSE[@]}" run -d --name "$name" bench sh -c "( $* ) > $DATA_DIR/$name.log 2>&1; echo \$? > $DATA_DIR/$name.exit"
  log "đang chạy tách rời: $name  (theo dõi: tail -f benchmark/$DATA_DIR/$name.log)"
}

kafka_topics() { docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 "$@"; }

# RAM trống của Windows (MB)
free_mb() {
  powershell.exe -NoProfile -Command "[int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" 2>/dev/null | tr -d '\r'
}

require_free_ram() {
  local f; f="$(free_mb || echo 99999)"
  if [ "${f:-0}" -lt "$MIN_FREE_MB" ]; then
    log "RAM trống ${f} MB < MIN_FREE_MB=${MIN_FREE_MB} MB — dừng để tránh container bị kill"; exit 3
  fi
}

# ---------------------------------------------------------------- ClickHouse (dùng biến RUN, L của script gọi)
CH_USER=clickhouse; CH_PW=123456; SPILL="${CH_SPILL_BYTES:-300000000}"
chq() { docker exec "$CH_CONTAINER" clickhouse-client --user="$CH_USER" --password="$CH_PW" -d "$BENCH_DB" -q "$1"; }
chq0() { docker exec "$CH_CONTAINER" clickhouse-client --user="$CH_USER" --password="$CH_PW" -q "$1"; }
# chạy cả file SQL trên bench db: đổi tên db ghi cứng, gắn log_comment để thu số đo từ query_log
chf() {
  local f="$1" st="$2"
  echo "  -- $(basename "$f")"
  sed "s/ecommercial_warehouse/$BENCH_DB/g" "$f" | docker exec -i "$CH_CONTAINER" clickhouse-client \
    --user="$CH_USER" --password="$CH_PW" -d "$BENCH_DB" \
    --max_bytes_before_external_sort="$SPILL" --max_bytes_before_external_group_by="$SPILL" \
    --allow_replace_partition_from_empty_source=1 \
    --log_comment="bench|$RUN|$L|$st|$(basename "$f")" --multiquery
}
# allow_replace_partition_from_empty_source: từ ClickHouse 26.x, `REPLACE PARTITION ... FROM <stage rỗng>` bị từ
# chối. Loader mart nạp lại toàn bộ nên stage rỗng = mart rỗng là đúng (vd mart 07 khi mức chưa có ngày sale).
# Chỉ bật cho benchmark (không sửa loader thật).

# ---------------------------------------------------------------- spark-submit tách rời (docker exec -d + file exit)
# cần HOST_MDIR (phía host) và SPARK_MDIR (trong spark_master) trỏ cùng một thư mục metrics
spark_running() { docker exec "$SPARK_CONTAINER" sh -c 'for p in /proc/[0-9]*/cmdline; do tr "\0" " " < "$p" 2>/dev/null; echo; done' | grep -q -- "$1"; }
spark_job() {
  local name="$1"; shift
  local exitf="$HOST_MDIR/$name.exit"
  if spark_running "$name.marker"; then
    echo "  $name đang chạy dở từ lần trước -> chờ"
  else
    rm -f "$exitf"
    mkdir -p "$HOST_MDIR/eventlog_$name"
    docker exec -d -w "${SPARK_JOB_DIR:-/opt/spark/work-dir/spark_job/benchmark}" "$SPARK_CONTAINER" sh -c "/opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --deploy-mode client \
      --driver-memory 500m --executor-memory 500m --executor-cores 1 \
      --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://$SPARK_MDIR/eventlog_$name \
      --conf spark.app.name=$name.marker \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,com.clickhouse:clickhouse-jdbc:0.8.3 \
      --conf spark.jars.ivy=/tmp/.ivy ${SPARK_EXTRA_CONF:-} $* > $SPARK_MDIR/$name.log 2>&1; echo \$? > $SPARK_MDIR/$name.exit"
  fi
  while [ ! -f "$exitf" ]; do sleep 5; done
  echo "  $name exit $(cat "$exitf")"; tail -3 "$HOST_MDIR/$name.log"
  return "$(cat "$exitf")"
}
