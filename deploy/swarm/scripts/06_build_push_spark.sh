#!/usr/bin/env bash
# Build + push image Spark arm64 (NO_PUSH=1 để chỉ build)
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; . "${HERE}/env/stack.env"; set +a

case "${SPARK_IMAGE}" in
  *'<REGISTRY>'*) echo "Thay <REGISTRY> trong env/stack.env (SPARK_IMAGE) trước"; exit 1 ;;
esac

if [ -n "${NO_PUSH:-}" ]; then OUT=--load; else OUT=--push; fi
docker buildx build --platform linux/arm64 ${OUT} -t "${SPARK_IMAGE}" "${HERE}/spark"
echo "OK: ${SPARK_IMAGE}"
