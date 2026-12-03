#!/usr/bin/env bash
# Dọn tài nguyên benchmark SAU KHI đã có báo cáo. Có hỏi xác nhận từng mục. Không đụng ecommercial_warehouse
# hay topic thật.
#   bash benchmark/scripts/99_cleanup.sh
source "$(dirname "$0")/lib.sh"
ask() { read -r -p "$1 [y/N] " x; [ "$x" = "y" ] || [ "$x" = "Y" ]; }
if ask "Xóa database ClickHouse $BENCH_DB (~7 GB ở mức 10M)?"; then
  docker exec "$CH_CONTAINER" clickhouse-client --user=clickhouse --password=123456 -q "DROP DATABASE IF EXISTS $BENCH_DB SYNC"
fi
if ask "Xóa database ClickHouse bench_opt (lượt thử tối ưu o1: raw + bronze, ~4 GB ở mức 10M)?"; then
  docker exec "$CH_CONTAINER" clickhouse-client --user=clickhouse --password=123456 -q "DROP DATABASE IF EXISTS bench_opt SYNC"
fi
if ask "Xóa topic Kafka $PRODUCT_TOPIC và $REVIEW_TOPIC (~5 GB)?"; then
  kafka_topics --delete --topic "$PRODUCT_TOPIC" || true
  kafka_topics --delete --topic "$REVIEW_TOPIC" || true
fi
if ask "Xóa checkpoint benchmark /opt/spark/checkpoints/bench (thư mục dùng chung master + 2 worker)?"; then
  docker exec "$SPARK_CONTAINER" rm -rf /opt/spark/checkpoints/bench 2>/dev/null || true
fi
if ask "Xóa CSV sinh ra benchmark/$DATA_DIR/{products,reviews,tmp} (~3 GB; giữ manifest, truth, kafka_levels)?"; then
  rm -rf "$BENCH_DIR/$DATA_DIR/products" "$BENCH_DIR/$DATA_DIR/reviews" "$BENCH_DIR/$DATA_DIR/tmp"
fi
log "xong. Docker vhdx không tự co: xem docs/disk_usage/compact_vhdx.ps1 nếu cần lấy lại dung lượng."
