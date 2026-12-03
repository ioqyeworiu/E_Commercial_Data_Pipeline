#!/usr/bin/env bash
# P5: nạp bộ dữ liệu vào Kafka MỘT LẦN (chạy tách rời) -> $DATA_DIR/kafka_levels.json
#   bash benchmark/scripts/20_load_kafka.sh          # tạo topic bench_* (nếu chưa có) rồi nạp
#   bash benchmark/scripts/20_load_kafka.sh --reset  # xóa + tạo lại 2 topic bench_* (chỉ topic benchmark) rồi nạp lại
source "$(dirname "$0")/lib.sh"
cd "$BENCH_DIR"
[ -f "$DATA_DIR/manifest.json" ] || { log "chưa có $DATA_DIR/manifest.json — chạy 10_generate.sh trước"; exit 1; }
if [ -f "$DATA_DIR/load_kafka.exit" ] && [ "$(cat "$DATA_DIR/load_kafka.exit")" = "0" ] && [ "${1:-}" != "--reset" ]; then
  log "đã nạp xong trước đó ($DATA_DIR/kafka_levels.json) — bỏ qua"; exit 0
fi
existing="$(kafka_topics --list | tr -d '\r')"
for t in "$PRODUCT_TOPIC" "$REVIEW_TOPIC"; do
  if grep -qx "$t" <<<"$existing"; then
    # topic đã có message mà lần nạp trước chưa xong -> phải tạo lại, nếu không offset cắt mức sẽ sai
    log "xóa topic benchmark cũ $t (nạp dở hoặc --reset)"
    kafka_topics --delete --topic "$t"
    sleep 5
  fi
  kafka_topics --create --topic "$t" --partitions "$TOPIC_PARTITIONS" --replication-factor 1 \
    --config retention.ms=-1 --config retention.bytes=-1 \
    --config message.timestamp.before.max.ms=9223372036854775807
done
rm -f "$DATA_DIR/load_kafka.exit" "$DATA_DIR/kafka_levels.json" "$DATA_DIR/load_kafka_progress.csv"
require_free_ram
bench_detach load_kafka python scripts/py/load_kafka.py --data "$DATA_DIR" \
  --product-topic "$PRODUCT_TOPIC" --review-topic "$REVIEW_TOPIC" --partitions "$TOPIC_PARTITIONS"
