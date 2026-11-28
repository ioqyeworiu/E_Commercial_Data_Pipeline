#!/usr/bin/env bash
# =============================================================================
# 00_prepare_hosts.sh - CHẠY TRÊN TỪNG WORKER (sudo), 1 lần trước khi deploy.
# Tạo thư mục bind mount cho kafka / keeper / clickhouse và gán quyền.
# Swarm KHÔNG tự tạo thư mục bind mount: thiếu thư mục thì task không khởi động được.
#
#   sudo DATA_ROOT=/data/ecom ./00_prepare_hosts.sh
#
# UID container: apache/kafka = 1000 ; clickhouse-server & clickhouse-keeper = 101 (user clickhouse).
# Cũng kiểm tra múi giờ host (yêu cầu Asia/Ho_Chi_Minh).
# =============================================================================
set -euo pipefail

DATA_ROOT="${DATA_ROOT:-/data/ecom}"
KAFKA_UID="${KAFKA_UID:-1000}"
CH_UID="${CH_UID:-101}"

mkdir -p "${DATA_ROOT}/kafka/data" \
         "${DATA_ROOT}/keeper/data" "${DATA_ROOT}/keeper/logs" \
         "${DATA_ROOT}/clickhouse/data" "${DATA_ROOT}/clickhouse/logs"

chown -R "${KAFKA_UID}:${KAFKA_UID}" "${DATA_ROOT}/kafka"
chown -R "${CH_UID}:${CH_UID}" "${DATA_ROOT}/keeper" "${DATA_ROOT}/clickhouse"
chmod -R u+rwX,g+rX,o-rwx "${DATA_ROOT}"

# ClickHouse cần mở nhiều file
if [ "$(ulimit -n)" -lt 65536 ]; then
  echo "WARN: ulimit -n của host < 65536 (container tự đặt nofile=262144, vẫn nên kiểm tra limits của Docker daemon)"
fi

tz="$(timedatectl show -p Timezone --value 2>/dev/null || cat /etc/timezone 2>/dev/null || echo unknown)"
if [ "${tz}" != "Asia/Ho_Chi_Minh" ]; then
  echo "WARN: múi giờ host là '${tz}'. Chạy: sudo timedatectl set-timezone Asia/Ho_Chi_Minh"
fi

echo "OK. Thư mục dữ liệu:"
ls -ld "${DATA_ROOT}"/*/*
