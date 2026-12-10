#!/usr/bin/env bash
# =============================================================================
# 01_label_nodes.sh - CHẠY TRÊN MANAGER. KIỂM TRA nhãn node `role` đủ 15 máy (không tự gán).
# deploy-compose.yml ghim service bằng nhãn node: node.labels.role == <tên>.
#   manager-1..3   : (spark-master chạy trên 1 trong 3 manager, ràng buộc node.role == manager)
#   dashboard-1..2 : dashboard-N        nginx-1..2  : nginx-N        haproxy-1..2 : haproxy-N
#   spark-wk-1..3  : spark-worker-N     storage-1..3: keeper-N + kafka-N + clickhouse-N
#
# Gán nhãn (nếu chưa): docker node update --label-add role=<tên> <tên-node>
#   ./01_label_nodes.sh
# =============================================================================
set -euo pipefail

want="manager-1 manager-2 manager-3 dashboard-1 dashboard-2 nginx-1 nginx-2
spark-wk-1 spark-wk-2 spark-wk-3 storage-1 storage-2 storage-3 haproxy-1 haproxy-2"

have="$(docker node ls -q | xargs docker node inspect --format '{{ index .Spec.Labels "role" }}')"
missing=0
for r in ${want}; do
  n="$(printf '%s\n' "${have}" | grep -cx "${r}" || true)"
  if [ "${n}" = "1" ]; then echo "OK      ${r}"
  elif [ "${n}" = "0" ]; then echo "THIẾU   ${r}"; missing=1
  else echo "TRÙNG   ${r} (${n} node)"; missing=1; fi
done
# 3 manager phải là manager thật
mgr="$(docker node ls --filter role=manager -q | wc -l)"
[ "${mgr}" -ge 3 ] || { echo "Chỉ có ${mgr} node manager (cần 3)"; missing=1; }
[ "${missing}" = 0 ] && echo "Nhãn đầy đủ." || { echo "Còn thiếu/trùng nhãn."; exit 1; }
