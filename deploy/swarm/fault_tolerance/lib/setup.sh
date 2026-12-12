# shellcheck shell=bash
# =============================================================================
# lib/setup.sh - chuẩn bị và dọn dữ liệu thử: setup, prepull, cleanup.
# Chỉ đụng tới database ft_test, topic ft_probe / ft_stream và thư mục _ft trên EFS.
# =============================================================================

ft_setup() {
  need_manager; need_secrets
  local h t ok=1

  hdr "1/4 ClickHouse: database ft_test (Replicated) trên từng replica"
  for h in ${FT_CH_HOSTS}; do
    if ch_i "${h}" --multiquery < "${FT_DIR}/sql/create_database.sql"; then info "${h}: OK"
    else warn "${h}: lỗi (replica down?) -> chạy lại './ft.sh setup' khi nó lên"; ok=0; fi
  done

  hdr "2/4 ClickHouse: bảng ft_test.probe, ft_test.spark_sink (chạy 1 lần trên ${FT_CH_WRITE}, tự lan)"
  ch_i "${FT_CH_WRITE}" --multiquery < "${FT_DIR}/sql/create_tables.sql" || die "tạo bảng lỗi trên ${FT_CH_WRITE}"
  for h in ${FT_CH_HOSTS}; do
    printf '  %-14s %s\n' "${h}" "$(ch_q "${h}" -q "SELECT arrayStringConcat(groupArray(concat(name, '=', engine)), '  ') FROM system.tables WHERE database = 'ft_test'" 2>&1 | head -1)"
  done
  info "Cả 3 replica phải thấy probe=ReplicatedMergeTree và spark_sink=ReplicatedMergeTree."

  hdr "3/4 Kafka: topic ${FT_PROBE_TOPIC}, ${FT_STREAM_TOPIC} (partition ${FT_PARTITIONS}, RF ${FT_RF}, min ISR ${FT_MIN_ISR})"
  for t in "${FT_PROBE_TOPIC}" "${FT_STREAM_TOPIC}"; do
    kbin kafka-topics --bootstrap-server "${FT_BOOT}" --create --if-not-exists --topic "${t}" \
      --partitions "${FT_PARTITIONS}" --replication-factor "${FT_RF}" \
      --config min.insync.replicas="${FT_MIN_ISR}" || { warn "tạo topic ${t} lỗi"; ok=0; }
  done

  hdr "4/4 EFS: mã job Spark + thông tin đăng nhập -> ${FT_EFS_DIR}"
  _setup_efs || ok=0

  hdr "Xong setup (lượt thử ${RUN_ID})"
  [ "${ok}" = 1 ] || warn "Có bước lỗi ở trên, xử lý rồi chạy lại './ft.sh setup' (các bước đều chạy lại được)."
  info "Tiếp theo: ./ft.sh probes start   (và trên laptop: ./ft.sh web <IP_nginx-1> <IP_nginx-2>)"
}

# Mã job + user/mật khẩu đặt trên EFS (thư mục checkpoints mà spark-master và 3 worker cùng mount):
# spark-master có dời sang manager khác vẫn thấy, không cần docker cp. Thư mục cred/ quyền 700, uid Spark.
_setup_efs() {
  local ckpt="${FT_EFS_DIR%/_ft}"
  if [ ! -d "${ckpt}" ]; then
    warn "Không thấy ${ckpt} (EFS chưa mount trên máy này). Bỏ qua phần Spark; muốn làm nhóm G thì chạy lại setup trên manager đã mount EFS."
    return 0
  fi
  sudo install -d -o "${FT_SPARK_UID}" -g "${FT_SPARK_UID}" -m 755 "${FT_EFS_DIR}" "${FT_EFS_DIR}/logs" || return 1
  sudo install -d -o "${FT_SPARK_UID}" -g "${FT_SPARK_UID}" -m 700 "${FT_EFS_DIR}/cred" || return 1
  sudo install -o "${FT_SPARK_UID}" -g "${FT_SPARK_UID}" -m 644 \
    "${FT_DIR}/spark/ft_stream.py" "${FT_DIR}/spark/submit.sh" "${FT_EFS_DIR}/" || return 1
  sudo install -o "${FT_SPARK_UID}" -g "${FT_SPARK_UID}" -m 600 \
    "${FT_SECRETS_DIR}/clickhouse_admin_username.txt" "${FT_EFS_DIR}/cred/user" || return 1
  sudo install -o "${FT_SPARK_UID}" -g "${FT_SPARK_UID}" -m 600 \
    "${FT_SECRETS_DIR}/clickhouse_admin_password.txt" "${FT_EFS_DIR}/cred/password" || return 1
  printf '%s\n' \
    "# Sinh bởi ft.sh setup - submit.sh nạp file này" \
    "FT_KAFKA_BOOTSTRAP=${FT_BOOT}" \
    "FT_TOPIC=${FT_STREAM_TOPIC}" \
    "FT_CH_URL=jdbc:clickhouse://${FT_CH_WRITE}:8123/ft_test" \
    "FT_CRED_DIR=${FT_EFS_IN_CONTAINER}/cred" \
    "FT_CHECKPOINT=file://${FT_EFS_IN_CONTAINER}/ck_ft_stream" \
    "FT_SPARK_NET_PREFIX=${FT_SPARK_NET_PREFIX}" \
    | sudo tee "${FT_EFS_DIR}/ft.env" >/dev/null || return 1
  sudo chown "${FT_SPARK_UID}:${FT_SPARK_UID}" "${FT_EFS_DIR}/ft.env"
  sudo ls -l "${FT_EFS_DIR}" | sed 's/^/  /'
}

# Kéo sẵn image để thời gian đo không tính thời gian pull:
#   docker:cli trên MỌI node (lệnh ./ft.sh kill dùng), image Spark trên 3 manager (spark-master có thể dời sang).
ft_prepull() {
  need_manager
  _run_global_job ft-prepull-cli "" "${FT_DOCKER_CLI_IMAGE}"
  if [ -n "${FT_SPARK_IMAGE}" ]; then
    _run_global_job ft-prepull-spark "node.role==manager" "${FT_SPARK_IMAGE}"
  else
    warn "Không có SPARK_IMAGE trong env/stack.env, bỏ qua kéo image Spark."
  fi
}

_run_global_job() {   # _run_global_job <tên> <constraint|""> <image>
  local name="$1" cons="$2" image="$3" args=() rc
  [ -n "${cons}" ] && args+=(--constraint "${cons}")
  hdr "Kéo ${image} (${cons:-mọi node})"
  docker service rm "${name}" >/dev/null 2>&1 || true
  docker service create --detach --quiet --with-registry-auth --name "${name}" \
    --mode global-job --restart-condition none ${args[@]+"${args[@]}"} \
    --entrypoint true "${image}" >/dev/null || { warn "tạo job ${name} lỗi"; return 1; }
  wait_service_done "${name}" 900; rc=$?
  { printf 'NODE\tSTATE\tERROR\n'; docker service ps "${name}" --format '{{.Node}}\t{{.CurrentState}}\t{{.Error}}'; } | table
  docker service rm "${name}" >/dev/null 2>&1 || true
  [ "${rc}" = 0 ] || warn "${name}: có node chưa kéo xong (node Down? hết giờ?)"
}

ft_cleanup() {
  need_manager; need_secrets
  local a h t
  if [ "${FT_YES:-}" != 1 ]; then
    read -r -p "Xoá database ft_test (3 replica), topic ${FT_PROBE_TOPIC}/${FT_STREAM_TOPIC}, thư mục ${FT_EFS_DIR}, dừng probe? Gõ yes: " a
    [ "${a}" = yes ] || die "Huỷ."
  fi
  ft_collect
  ft_probes_stop
  for t in $(docker ps -a --filter label=ft=kload --format '{{.Names}}'); do docker rm -f "${t}" >/dev/null; done

  hdr "Xoá database ft_test trên từng replica"
  for h in ${FT_CH_HOSTS}; do
    if ch_i "${h}" --multiquery < "${FT_DIR}/sql/drop_database.sql"; then info "${h}: đã xoá"
    else warn "${h}: lỗi, chạy lại cleanup khi replica này lên"; fi
  done

  hdr "Xoá topic"
  for t in "${FT_PROBE_TOPIC}" "${FT_STREAM_TOPIC}"; do
    kbin kafka-topics --bootstrap-server "${FT_BOOT}" --delete --if-exists --topic "${t}" && info "${t}: đã xoá"
  done

  if [ -d "${FT_EFS_DIR}" ]; then
    hdr "Xoá ${FT_EFS_DIR} (mã job, mật khẩu, checkpoint ft_stream)"
    sudo rm -rf "${FT_EFS_DIR}" && info "đã xoá"
  fi
  rm -f "${RESULTS_DIR}/.current"
  info "Kết quả giữ lại ở results/${RUN_ID}/ và results/${RUN_ID}.tar.gz"
}
