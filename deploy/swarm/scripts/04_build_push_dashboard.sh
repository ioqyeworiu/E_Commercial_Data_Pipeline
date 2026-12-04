#!/usr/bin/env bash
# =============================================================================
# 04_build_push_dashboard.sh - CHẠY TRÊN MÁY CÓ MÃ NGUỒN DỰ ÁN (máy bạn) + Docker,
# TRƯỚC khi deploy. Swarm không build image và worker không có mã nguồn, nên code
# dashboard + SQL được đóng vào image rồi push lên registry.
#
#   ./04_build_push_dashboard.sh                 # build + push
#   NO_PUSH=1 ./04_build_push_dashboard.sh       # chỉ build
# Image lấy từ DASHBOARD_IMAGE trong env/stack.env (phải thay <REGISTRY> trước).
# Nhớ `docker login <registry>` trước. Mọi node phải pull được image.
# =============================================================================
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT="$(cd "${HERE}/../.." && pwd)"
set -a; . "${HERE}/env/stack.env"; set +a

case "${DASHBOARD_IMAGE}" in
  *'<REGISTRY>'*) echo "Thay <REGISTRY> trong env/stack.env (DASHBOARD_IMAGE) trước"; exit 1 ;;
esac

CTX="$(mktemp -d)"
trap 'rm -rf "${CTX}"' EXIT
mkdir -p "${CTX}/app" "${CTX}/sql"
cp -r "${ROOT}/src/python/dashboard/." "${CTX}/app/"
cp -r "${ROOT}/src/sql_script/clickhouse/query_dashboard/." "${CTX}/sql/"
cp "${HERE}/dashboard/Dockerfile" "${CTX}/Dockerfile"
# bỏ rác khi chạy dev
find "${CTX}/app" -name '__pycache__' -type d -prune -exec rm -rf {} + 2>/dev/null || true

docker build -t "${DASHBOARD_IMAGE}" "${CTX}"
if [ -z "${NO_PUSH:-}" ]; then
  docker push "${DASHBOARD_IMAGE}"
fi
echo "OK: ${DASHBOARD_IMAGE}"
