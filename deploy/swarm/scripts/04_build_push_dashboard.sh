#!/usr/bin/env bash
# Build + push image dashboard (NO_PUSH=1 để chỉ build)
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

# Máy AWS là arm64: build chéo bằng buildx
if [ -n "${NO_PUSH:-}" ]; then OUT=--load; else OUT=--push; fi
docker buildx build --platform linux/arm64 ${OUT} -t "${DASHBOARD_IMAGE}" "${CTX}"
echo "OK: ${DASHBOARD_IMAGE}"
