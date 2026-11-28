#!/usr/bin/env bash
# =============================================================================
# 01_label_nodes.sh - CHẠY TRÊN MANAGER. Gán nhãn slot=1|2|3 cho 3 worker.
# deploy-compose.yml ghim mỗi kafka-N / keeper-N / clickhouse-N vào node có slot=N,
# nên dữ liệu bind mount luôn ở đúng máy (Swarm không đẩy task sang máy khác).
#
#   ./01_label_nodes.sh <hostname-worker-1> <hostname-worker-2> <hostname-worker-3>
#   (hostname xem bằng `docker node ls`)
# =============================================================================
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "Usage: $0 <worker1> <worker2> <worker3>   (tên node theo 'docker node ls')" >&2
  exit 1
fi

i=1
for node in "$@"; do
  docker node update --label-add "slot=${i}" "${node}"
  i=$((i + 1))
done

echo "--- nhãn hiện tại ---"
for node in "$@"; do
  printf '%s: ' "${node}"
  docker node inspect "${node}" --format '{{ .Spec.Labels }}'
done
