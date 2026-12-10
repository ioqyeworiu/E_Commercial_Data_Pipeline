#!/usr/bin/env bash
# =============================================================================
# 06_build_push_spark.sh - CHẠY TRÊN MÁY CÓ DOCKER (máy bạn), TRƯỚC khi deploy.
# Build image Spark (spark + python-dotenv) cho linux/arm64 (máy AWS Graviton) và push registry.
# Cần buildx; trên máy x86 build chéo bằng QEMU (docker run --privileged tonistiigi/binfmt --install arm64).
#
#   ./06_build_push_spark.sh                 # build + push
#   NO_PUSH=1 ./06_build_push_spark.sh       # chỉ build (nạp vào docker local)
# Image lấy từ SPARK_IMAGE trong env/stack.env (phải thay <REGISTRY> trước). Nhớ `docker login <registry>`.
# =============================================================================
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; . "${HERE}/env/stack.env"; set +a

case "${SPARK_IMAGE}" in
  *'<REGISTRY>'*) echo "Thay <REGISTRY> trong env/stack.env (SPARK_IMAGE) trước"; exit 1 ;;
esac

if [ -n "${NO_PUSH:-}" ]; then OUT=--load; else OUT=--push; fi
docker buildx build --platform linux/arm64 ${OUT} -t "${SPARK_IMAGE}" "${HERE}/spark"
echo "OK: ${SPARK_IMAGE}"
