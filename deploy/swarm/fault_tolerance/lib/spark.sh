# shellcheck shell=bash
# =============================================================================
# lib/spark.sh - điều khiển job thử spark/ft_stream.py (nhóm G).
# Job chạy như mọi job của dự án: spark-submit BÊN TRONG container spark-master (client mode),
# nên spark-submit / spark-stop phải chạy trên ĐÚNG manager đang giữ spark-master.
# Mã job + log nằm trên EFS (setup chép vào), đọc được từ mọi manager.
# =============================================================================

_spark_container() { docker ps -q -f "name=$(svc spark-master)." | head -1; }

_spark_local_or_die() {
  local c node
  c="$(_spark_container)"
  if [ -z "${c}" ]; then
    node="$(svc_node spark-master 2>/dev/null)"
    die "spark-master không chạy trên máy này mà ở node '${node:-?}'. SSH vào node đó rồi chạy lại lệnh, hoặc gõ thẳng:
  docker exec -d \$(docker ps -q -f name=$(svc spark-master).) bash ${FT_EFS_IN_CONTAINER}/submit.sh"
  fi
  printf '%s' "${c}"
}

ft_spark_submit() {
  local c
  c="$(_spark_local_or_die)" || exit 1
  docker exec "${c}" test -f "${FT_EFS_IN_CONTAINER}/submit.sh" || die "chưa có ${FT_EFS_IN_CONTAINER}/submit.sh trên EFS: chạy ./ft.sh setup trên một manager đã mount EFS"
  if docker exec "${c}" sh -c 'ps -eo args 2>/dev/null | grep -v grep | grep -q "_ft/ft_stream.py"'; then
    die "ft_stream đang chạy rồi (./ft.sh spark-stop để dừng)"
  fi
  docker exec -d "${c}" bash "${FT_EFS_IN_CONTAINER}/submit.sh"
  mark "spark submit ft_stream"
  info "Job khởi động mất ~30-60 s (tải package lần đầu lâu hơn). Xem: ./ft.sh spark-log ; ./ft.sh status spark"
}

ft_spark_stop() {
  local c
  c="$(_spark_local_or_die)" || exit 1
  if docker exec "${c}" pkill -f "_ft/ft_stream.py"; then mark "spark stop ft_stream"
  else warn "không thấy ft_stream đang chạy trong container này"; fi
}

ft_spark_log() {
  local n="${1:-40}" f
  f="$(ls -t "${FT_EFS_DIR}"/logs/ft_stream_*.log 2>/dev/null | head -1)"
  [ -n "${f}" ] || die "chưa có log trong ${FT_EFS_DIR}/logs (chưa submit, hoặc máy này chưa mount EFS)"
  hdr "${f}"
  grep -vE 'NativeCodeLoader|Ivy Default Cache|:: (resolving|loading|retrieving)|confs: \[|found .* in central|downloading https' "${f}" \
    | tail -n "${n}"
}
