#!/usr/bin/env bash
# Tạo thư mục bind mount theo ROLE, chạy sudo trên từng máy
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

# Nên gắn EBS riêng cho DATA_ROOT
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
