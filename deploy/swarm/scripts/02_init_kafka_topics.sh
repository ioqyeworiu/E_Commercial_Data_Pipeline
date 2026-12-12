#!/usr/bin/env bash
# Tạo topic Kafka (auto create đã tắt), chạy trên manager
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; . "${HERE}/env/stack.env"; set +a

PARTITIONS="${PARTITIONS:-6}"
RF="${RF:-3}"
MIN_ISR="${MIN_ISR:-2}"
BOOT="kafka-1:9093,kafka-2:9093,kafka-3:9093"

for topic in product_data_changes user_review; do
  docker run --rm --network kafka-net "${KAFKA_IMAGE}" \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOT}" \
    --create --if-not-exists --topic "${topic}" \
    --partitions "${PARTITIONS}" --replication-factor "${RF}" \
    --config min.insync.replicas="${MIN_ISR}"
done

docker run --rm --network kafka-net "${KAFKA_IMAGE}" \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOT}" --describe
