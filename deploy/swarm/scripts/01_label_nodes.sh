#!/usr/bin/env bash
# Kiểm tra nhãn role của 15 node (không tự gán)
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
