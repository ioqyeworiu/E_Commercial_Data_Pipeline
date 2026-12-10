#!/usr/bin/env bash
# =============================================================================
# 00_prepare_hosts.sh - CHẠY TRÊN TỪNG MÁY (sudo), 1 lần trước khi deploy.
# Tạo thư mục bind mount theo vai trò máy và gán quyền. Swarm KHÔNG tự tạo thư mục
# bind mount: thiếu thư mục thì task không khởi động được.
#
#   sudo ROLE=manager ./00_prepare_hosts.sh   # manager-1..3 : spark-master (log, metrics)
#   sudo ROLE=spark   ./00_prepare_hosts.sh   # spark-wk-1..3: spark-worker (log, work, local)
#   sudo ROLE=storage ./00_prepare_hosts.sh   # storage-1..3 : keeper + kafka + clickhouse
#   sudo ROLE=none    ./00_prepare_hosts.sh   # haproxy / dashboard / nginx: không có dữ liệu, chỉ kiểm tra múi giờ
#   (DATA_ROOT mặc định /data/ecom)
#
# UID container: apache/kafka = 1000 ; clickhouse-server & clickhouse-keeper = 101 ; spark = 185.
# Thư mục trên EFS (checkpoint, recovery) tạo bằng scripts/05_mount_efs.sh, không phải ở đây.
# =============================================================================
set -euo pipefail

ROLE="${ROLE:?Đặt ROLE=manager|spark|storage|none}"
DATA_ROOT="${DATA_ROOT:-/data/ecom}"
KAFKA_UID="${KAFKA_UID:-1000}"
CH_UID="${CH_UID:-101}"
SPARK_UID="${SPARK_UID:-185}"

case "${ROLE}" in
  manager)
    mkdir -p "${DATA_ROOT}/spark/master/logs" "${DATA_ROOT}/spark/master/metrics" "${DATA_ROOT}/spark/master/local"
    chown -R "${SPARK_UID}:${SPARK_UID}" "${DATA_ROOT}/spark"
    ;;
  spark)
    mkdir -p "${DATA_ROOT}/spark/worker/logs" "${DATA_ROOT}/spark/worker/work" "${DATA_ROOT}/spark/worker/local"
    chown -R "${SPARK_UID}:${SPARK_UID}" "${DATA_ROOT}/spark"
    ;;
  storage)
    mkdir -p "${DATA_ROOT}/keeper/data" "${DATA_ROOT}/keeper/logs" \
             "${DATA_ROOT}/kafka/data" \
             "${DATA_ROOT}/clickhouse/data" "${DATA_ROOT}/clickhouse/logs"
    chown -R "${CH_UID}:${CH_UID}"       "${DATA_ROOT}/keeper" "${DATA_ROOT}/clickhouse"
    chown -R "${KAFKA_UID}:${KAFKA_UID}" "${DATA_ROOT}/kafka"
    ;;
  none) ;;
  *) echo "ROLE phải là manager|spark|storage|none"; exit 1 ;;
esac
[ "${ROLE}" = none ] || chmod 755 "${DATA_ROOT}"

# ClickHouse / Kafka cần mở nhiều file
if [ "$(ulimit -n)" -lt 65536 ]; then
  echo "WARN: ulimit -n của host < 65536 (container tự đặt nofile=262144, vẫn nên kiểm tra limits của Docker daemon)"
fi

tz="$(timedatectl show -p Timezone --value 2>/dev/null || cat /etc/timezone 2>/dev/null || echo unknown)"
if [ "${tz}" != "Asia/Ho_Chi_Minh" ]; then
  echo "WARN: múi giờ host là '${tz}'. Chạy: sudo timedatectl set-timezone Asia/Ho_Chi_Minh"
fi

# Khuyến nghị: gắn EBS RIÊNG cho ${DATA_ROOT}. Đĩa gốc đầy (Spark spill, Kafka, ClickHouse) làm hỏng cả Docker + OS.
if [ "${ROLE}" != "none" ]; then
  if [ "$(df --output=source "${DATA_ROOT}" | tail -1)" = "$(df --output=source / | tail -1)" ]; then
    echo "WARN: ${DATA_ROOT} nằm cùng đĩa với / . Nên gắn một volume EBS riêng mount vào ${DATA_ROOT} (EBS không tự co, hãy chọn cỡ đủ)."
  fi
  df -h "${DATA_ROOT}" | tail -1 | awk '{print "Đĩa chứa DATA_ROOT: tổng "$2", trống "$4" ("$5" đã dùng)"}'
fi

if [ "${ROLE}" != "none" ]; then
  echo "OK. Thư mục dữ liệu:"
  find "${DATA_ROOT}" -mindepth 2 -maxdepth 3 -type d -exec ls -ld {} +
else
  echo "OK (ROLE=none, không có thư mục dữ liệu)."
fi
