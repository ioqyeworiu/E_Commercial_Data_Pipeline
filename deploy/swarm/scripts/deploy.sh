#!/usr/bin/env bash
# =============================================================================
# deploy.sh - CHẠY TRÊN MANAGER, từ bất kỳ thư mục nào.
# Nạp env/stack.env + env/resources.env (để nội suy ${VAR}) rồi render compose và đẩy vào Swarm:
#
#   ./deploy.sh            # deploy / cập nhật stack
#   ./deploy.sh config     # chỉ in compose đã render (kiểm tra, không deploy)
#   ./deploy.sh rm         # gỡ stack (KHÔNG xoá dữ liệu bind mount)
#
# Vì sao phải chạy qua script: `docker stack deploy` chỉ nội suy ${VAR} từ biến môi trường
# của shell, không tự đọc env/stack.env, env/resources.env. Script `set -a` nạp 2 file đó rồi
# gọi thẳng `docker stack deploy -c deploy-compose.yml`.
# KHÔNG dùng `docker compose config | docker stack deploy -c -`: compose chuẩn hoá cpus thành số
# (stack báo "cpus: must be a string"), published thành chuỗi và thêm khoá `name:`.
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
# Mọi biến khai báo trong 2 file env phải có giá trị (docker stack không luôn báo lỗi với ${VAR:?},
# ví dụ KAFKA_HEAP thiếu thì nó render "-Xms -Xmx" mà không dừng).
missing=""
for v in $(grep -hoE '^[A-Z_][A-Z0-9_]*=' env/stack.env env/resources.env | tr -d '='); do
  [ -n "${!v:-}" ] || missing="${missing} ${v}"
done
[ -z "${missing}" ] || { echo "Biến rỗng trong env/stack.env hoặc env/resources.env:${missing}"; exit 1; }
for f in secrets/clickhouse_admin_username.txt secrets/clickhouse_admin_password.txt; do
  [ -s "$f" ] || { echo "Thiếu $f (tạo từ $f.template)"; exit 1; }
done
if grep -v '^[[:space:]]*#' env/stack.env | grep -q '<REGISTRY>'; then
  echo "Chưa thay <REGISTRY> trong env/stack.env (DASHBOARD_IMAGE, SPARK_IMAGE)"; exit 1
fi

case "${cmd}" in
  config)
    docker stack config -c deploy-compose.yml
    ;;
  deploy)
    docker stack deploy --with-registry-auth --prune -c deploy-compose.yml "${STACK}"
    echo "Theo dõi: docker stack ps ${STACK} ; docker stack services ${STACK}"
    ;;
  rm)
    docker stack rm "${STACK}"
    ;;
  *)
    echo "Usage: $0 [deploy|config|rm]"; exit 1
    ;;
esac
