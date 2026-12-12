# shellcheck shell=bash
# =============================================================================
# lib/fault.sh - gây lỗi + đánh dấu ca thử.
#   begin FT-xx / end           : mở / đóng 1 ca (mốc thời gian, status trước-sau, báo cáo gián đoạn)
#   down <svc..> / up <svc..>   : dừng có kiểm soát (scale 0) / bật lại (scale 1), tự ghi mốc
#   kill <svc>                  : giả lập crash (docker kill trên đúng node, qua 1 job Swarm), tự ghi mốc
#   where [svc]                 : service đang ở node nào, IP, lệnh gây lỗi mẫu
#   sql <host> "<câu lệnh>"     : chạy SQL trên 1 replica (hoặc < file.sql)
# Tên service là tên trong deploy-compose.yml, không có tiền tố stack: clickhouse-2, kafka-1, haproxy-1...
# =============================================================================

ft_begin() {
  local id="${1:?Cách dùng: ./ft.sh begin FT-xx}"
  local cur; cur="$(current_test)"
  [ -z "${cur}" ] || warn "ca ${cur} chưa 'end', chuyển sang ${id}"
  echo "${id}" > "${RUN_DIR}/.current_test"
  mkdir -p "${RUN_DIR}/${id}"
  mark "BEGIN"
  if [ "${FT_SKIP_STATUS:-0}" != 1 ]; then
    FT_STATUS_OUT="${RUN_DIR}/${id}/status_before.log" ft_status >/dev/null
    info "status trước ca: results/${RUN_ID}/${id}/status_before.log"
  fi
}

ft_end() {
  local id from to
  id="$(current_test)"; [ -n "${id}" ] || die "chưa có ca nào đang mở (./ft.sh begin FT-xx)"
  mark "END"
  if [ "${FT_SKIP_STATUS:-0}" != 1 ]; then
    FT_STATUS_OUT="${RUN_DIR}/${id}/status_after.log" ft_status
  fi
  read -r from to < <(_test_window "${id}")
  {
    printf '# %s | lượt %s | %s -> %s\n' "${id}" "${RUN_ID}" "$(fmt_dt "${from}")" "$(fmt_dt "${to}")"
    hdr "Các mốc của ${id}"
    _marks_between "${from}" "${to}"
    _outage_report "read (ft-read: SELECT qua ${FT_CH_READ})"   "${from}" "${to}" < <(_probe_lines read)
    _outage_report "write (ft-write: INSERT vào ${FT_CH_WRITE})" "${from}" "${to}" < <(_probe_lines write)
  } | tee "${RUN_DIR}/${id}/outage.txt"
  hdr "Điền vào phiếu"
  info "Báo cáo lưu ở results/${RUN_ID}/${id}/outage.txt"
  info "Probe web trên laptop:  ./ft.sh outage web ${from} ${to}"
  rm -f "${RUN_DIR}/.current_test"
}

ft_down() {
  need_manager
  [ $# -gt 0 ] || die "Cách dùng: ./ft.sh down <service> [service...]   (vd: clickhouse-2)"
  local s
  for s in "$@"; do svc_exists "${s}"; done
  for s in "$@"; do
    mark "down ${s}"
    docker service scale --detach "$(svc "${s}")=0" >/dev/null || warn "scale ${s}=0 lỗi"
  done
  info "Bật lại: ./ft.sh up $*"
}

ft_up() {
  need_manager
  [ $# -gt 0 ] || die "Cách dùng: ./ft.sh up <service> [service...]"
  local s
  for s in "$@"; do svc_exists "${s}"; done
  for s in "$@"; do
    mark "up ${s}"
    docker service scale --detach "$(svc "${s}")=1" >/dev/null || warn "scale ${s}=1 lỗi"
  done
  info "Theo dõi tới khi chạy lại: ./ft.sh status swarm  (hoặc docker service ps $(svc "$1"))"
}

# Giả lập crash: một job Swarm ngắn gắn vào đúng node đang chạy task, dùng docker.sock của node đó để docker kill.
# Không cần SSH. Mốc thời gian lấy đúng lúc kill trên node. Swarm sẽ tự dựng lại task (restart_policy: any, delay 10s).
ft_kill() {
  need_manager
  local s="${1:?Cách dùng: ./ft.sh kill <service>}" node job out ep kill_sh
  svc_exists "${s}"
  node="$(svc_node "${s}")"; [ -n "${node}" ] || die "${s} không có task đang chạy"
  job="ft-kill-$(date +%s)"
  read -r -d '' kill_sh <<'EOF' || true
c=$(docker ps -q -f "name=$1" | head -1)
[ -n "$c" ] || { echo "NOCONTAINER $1"; exit 1; }
echo "KILLED $(date +%s) $c"
docker kill "$c" >/dev/null
EOF
  info "kill ${s} trên node ${node} (job Swarm ${job}, mất vài giây)..."
  docker service create --detach --quiet --name "${job}" --mode replicated-job --restart-condition none \
    --constraint "node.hostname==${node}" \
    --mount type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock \
    "${FT_DOCKER_CLI_IMAGE}" sh -c "${kill_sh}" sh "$(svc "${s}")." >/dev/null || die "tạo job kill lỗi"
  wait_service_done "${job}" 180
  out="$(docker service logs --raw "${job}" 2>&1)"
  docker service rm "${job}" >/dev/null 2>&1
  ep="$(printf '%s\n' "${out}" | awk '$1 == "KILLED" { print $2; exit }')"
  if [ -n "${ep}" ]; then
    mark_at "${ep}" "kill ${s} (${node})"
  else
    warn "không kill được ${s}: $(printf '%s' "${out}" | tail -2 | tr '\n' ' ')"
    warn "Làm tay: ssh vào ${node} rồi chạy: docker kill \$(docker ps -q -f name=$(svc "${s}").)  và ./ft.sh mark \"kill ${s}\""
    return 1
  fi
}

ft_where() {
  need_manager
  if [ $# -eq 0 ] || [ "$1" = all ]; then
    hdr "Vị trí các task đang chạy (stack ${STACK})"
    {
      printf 'SERVICE\tNODE\tSTATE\n'
      docker stack ps "${STACK}" --filter desired-state=running --format '{{.Name}}\t{{.Node}}\t{{.CurrentState}}' \
        | sed "s/^${STACK}_//; s/\.[0-9][0-9]*\t/\t/" | sort
    } | table
    return 0
  fi
  local s="$1" id node st ips
  svc_exists "${s}"
  hdr "${s}"
  docker service ps "$(svc "${s}")" --filter desired-state=running --no-trunc --format '{{.ID}}\t{{.Node}}\t{{.CurrentState}}' \
    | while IFS=$'\t' read -r id node st; do
        ips="$(docker inspect --format '{{range .NetworksAttachments}}{{.Network.Spec.Name}}={{range .Addresses}}{{.}} {{end}}{{end}}' "${id}" 2>/dev/null)"
        info "node: ${node} | ${st}"
        info "IP của task: ${ips:-?}"
      done
  info "VIP của service: $(docker service inspect "$(svc "${s}")" --format '{{range .Endpoint.VirtualIPs}}{{.Addr}} {{end}}')"
  info "Gây lỗi: ./ft.sh down ${s}   |   ./ft.sh kill ${s}   |   trên node: docker kill \$(docker ps -q -f name=$(svc "${s}").)"
}

ft_sql() {
  need_manager; need_secrets
  local h="${1:?Cách dùng: ./ft.sh sql <clickhouse-N> \"<câu lệnh>\"   hoặc   ./ft.sh sql <clickhouse-N> < file.sql}"
  shift
  if [ $# -gt 0 ]; then ch_q "${h}" --format PrettyCompactMonoBlock -q "$*"
  else ch_i "${h}" --multiquery; fi
}
