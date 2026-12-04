#!/usr/bin/env bash
# =============================================================================
# 01_label_nodes.sh - CHẠY TRÊN MANAGER. Gán nhãn tier + slot cho từng nhóm 3 máy.
# deploy-compose.yml ghim service bằng nhãn node:
#   tier=keeper  3 manager : keeper-N
#   tier=db      3 worker  : kafka-N + clickhouse-N (dữ liệu bind mount ở đúng máy)
#   tier=dash    3 worker  : dashboard-N (đọc clickhouse-N)
#   tier=lb      3 worker  : nginx-lb (global)
#
#   ./01_label_nodes.sh <keeper|db|dash|lb> <node-1> <node-2> <node-3>
#   (tên node xem bằng `docker node ls`; thứ tự = slot 1, 2, 3)
# Chạy 4 lần:
#   ./01_label_nodes.sh keeper <m1> <m2> <m3>
#   ./01_label_nodes.sh db     <w1> <w2> <w3>
#   ./01_label_nodes.sh dash   <d1> <d2> <d3>
#   ./01_label_nodes.sh lb     <l1> <l2> <l3>
# Lưu ý: dashboard-N đọc clickhouse-N nên slot của dash nên theo slot của db.
# =============================================================================
set -euo pipefail

if [ "$#" -ne 4 ]; then
  echo "Usage: $0 <keeper|db|dash|lb> <node-1> <node-2> <node-3>" >&2
  exit 1
fi

tier="$1"; shift
case "${tier}" in
  keeper|db|dash|lb) ;;
  *) echo "tier phải là keeper|db|dash|lb" >&2; exit 1 ;;
esac

i=1
for node in "$@"; do
  docker node update --label-add "tier=${tier}" --label-add "slot=${i}" "${node}"
  i=$((i + 1))
done

echo "--- nhãn hiện tại ---"
for node in "$@"; do
  printf '%s: ' "${node}"
  docker node inspect "${node}" --format '{{ .Spec.Labels }}'
done
