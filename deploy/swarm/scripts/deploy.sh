#!/usr/bin/env bash
# =============================================================================
# deploy.sh - CHẠY TRÊN MANAGER, từ bất kỳ thư mục nào.
# Nạp env/stack.env + env/resources.env (để nội suy ${VAR}) rồi render compose và đẩy vào Swarm:
#
#   ./deploy.sh            # deploy / cập nhật stack
#   ./deploy.sh config     # chỉ in compose đã render (kiểm tra, không deploy)
#   ./deploy.sh rm         # gỡ stack (KHÔNG xoá dữ liệu bind mount)
#
# Lý do dùng `docker compose config | docker stack deploy -c -`:
# `docker stack deploy` không đọc file .env và không nội suy biến từ file;
# `docker compose config` render env_file + biến thành 1 file hoàn chỉnh.
# Cần Docker Compose v2 plugin trên manager.
#
# Kiểm tra trước khi chạy: nhãn node đủ (01), thư mục trên từng máy (00), EFS (05),
# secrets/*.txt tạo từ *.template, đã build + push image dashboard (04) và spark (06)
# và điền <REGISTRY> trong env/stack.env.
# =============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${HERE}"

set -a
# shellcheck disable=SC1091
. ./env/stack.env
. ./env/resources.env
set +a

STACK="${STACK_NAME:-ecom}"
cmd="${1:-deploy}"

# --- kiểm tra tối thiểu ---
for f in secrets/clickhouse_admin_username.txt secrets/clickhouse_admin_password.txt; do
  [ -s "$f" ] || { echo "Thiếu $f (tạo từ $f.template)"; exit 1; }
done
if grep -v '^[[:space:]]*#' env/stack.env | grep -q '<REGISTRY>'; then
  echo "Chưa thay <REGISTRY> trong env/stack.env (DASHBOARD_IMAGE, SPARK_IMAGE)"; exit 1
fi

case "${cmd}" in
  config)
    docker compose -f deploy-compose.yml config
    ;;
  deploy)
    docker compose -f deploy-compose.yml config \
      | docker stack deploy --with-registry-auth --prune -c - "${STACK}"
    echo "Theo dõi: docker stack ps ${STACK} ; docker stack services ${STACK}"
    ;;
  rm)
    docker stack rm "${STACK}"
    ;;
  *)
    echo "Usage: $0 [deploy|config|rm]"; exit 1
    ;;
esac
