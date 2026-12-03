#!/usr/bin/env bash
# Chuẩn bị môi trường benchmark (chạy lại được, không phá gì):
#   bash benchmark/scripts/00_setup.sh
# - build image công cụ bench-tools:py311 (python 3.11 + numpy/pandas/matplotlib/confluent-kafka)
# - bật Kafka (heap 512m qua override), Spark master + 2 worker (checkpoint dùng chung), ClickHouse
# - kiểm tra: 2 worker ALIVE, thư mục checkpoint dùng chung, file job trong spark_master khớp md5 bản local, RAM, đĩa
source "$(dirname "$0")/lib.sh"
cd "$REPO_DIR"
set +e
ok=1
"${COMPOSE[@]}" build bench >/dev/null && log "image bench-tools:py311 OK" || { log "build bench-tools lỗi"; ok=0; }

up() {   # chỉ bật service đang tắt: container đã có -> docker start (không tạo lại) ; chưa có -> compose up --no-deps
  local svc="$1" cname="$2"; shift 2
  local st; st="$(docker inspect -f '{{.State.Running}}' "$cname" 2>/dev/null)"
  if [ "$st" = "false" ]; then
    docker start "$cname" >/dev/null && log "bật $cname" || { log "không bật được $cname"; ok=0; }
  elif [ -z "$st" ]; then
    docker compose "$@" up -d --no-deps "$svc" >/dev/null 2>&1 && log "tạo + bật $cname" || { log "không tạo được $cname"; ok=0; }
  fi
}
up clickhouse_server clickhouse_server -f docker-compose.yml
heap="$(docker inspect kafka_1 --format '{{range .Config.Env}}{{println .}}{{end}}' 2>/dev/null | grep KAFKA_HEAP_OPTS)"
if [ "$heap" != "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m" ]; then
  docker compose -f docker-compose.yml -f benchmark/docker/kafka-heap.override.yml up -d --no-deps kafka_1 >/dev/null 2>&1 \
    && log "kafka_1 tạo lại với heap 512m (benchmark/docker/kafka-heap.override.yml)"
else
  up kafka_1 kafka_1 -f docker-compose.yml -f benchmark/docker/kafka-heap.override.yml
fi
up spark_master spark_master -f docker-compose.yml
for i in $(seq 1 24); do [ "$(docker inspect -f '{{.State.Health.Status}}' spark_master)" = healthy ] && break; sleep 5; done
up spark_worker_1 spark_worker_1 -f docker-compose.yml
up spark_worker_2 spark_worker_2 -f docker-compose.yml
sleep 5

alive=$(docker exec spark_master sh -c 'curl -s localhost:8080/json/' 2>/dev/null | grep -c '"state" : "ALIVE"')
[ "$alive" -ge 2 ] && log "Spark: $alive worker ALIVE" || { log "Spark: chỉ $alive worker ALIVE (cần 2)"; ok=0; }
for c in spark_worker_1 spark_worker_2; do
  docker exec "$c" test -d /opt/spark/checkpoints || { log "$c chưa mount /opt/spark/checkpoints dùng chung (docker-compose.yml)"; ok=0; }
done
J=/opt/spark/work-dir/spark_job
for f in benchmark/jobs/*.py; do
  a=$(docker exec spark_master md5sum "$J/benchmark/$(basename "$f")" 2>/dev/null | cut -c1-32); b=$(md5sum "$f" | cut -c1-32)
  [ "$a" = "$b" ] || { log "LỆCH / THIẾU trong spark_master: $J/benchmark/$(basename "$f")"; ok=0; }
done
for f in ETL/a_raw/load_raw_review_snapshot.py ETL/b_bronze/load_bronze_product_snapshot.py \
         ETL/b_bronze/load_bronze_review_snapshot.py ETL/b_bronze/preprocessing_func/product_snapshot_norm.py \
         ETL/b_bronze/preprocessing_func/review_snapshot_norm.py; do
  a=$(docker exec spark_master md5sum "$J/$f" 2>/dev/null | cut -c1-32); b=$(md5sum "src/python/$f" | cut -c1-32)
  [ "$a" = "$b" ] || { log "LỆCH / THIẾU trong spark_master: $J/$f (bản local: src/python/$f)"; ok=0; }
done
log "RAM trống Windows: $(free_mb) MB (cần ≥ $MIN_FREE_MB)"
df -h "$BENCH_DIR" | tail -1 | awk '{print "  Đĩa: còn "$4" / "$2}'
[ "$ok" = 1 ] && log "setup OK" || { log "setup CÒN LỖI (xem các dòng trên)"; exit 1; }
