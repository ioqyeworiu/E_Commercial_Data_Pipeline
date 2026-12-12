# shellcheck shell=bash
# =============================================================================
# lib/probes.sh - các phép đo chạy liên tục trong lúc gây lỗi.
#   ft-read   : SELECT hostName() qua haproxy:8123 mỗi giây   (đường đọc của dashboard)
#   ft-write  : INSERT 1 dòng vào clickhouse-1 mỗi giây       (đường ghi của Spark/ETL)
#   web       : GET /_stcore/health qua từng nginx (chạy trên LAPTOP, ngoài cụm)
#   kafka-load: kafka-producer-perf-test acks=all vào topic thử
# Mỗi dòng log probe: "<epoch> OK|FAIL <chi tiết>"  (lib/report.sh đọc định dạng này).
# =============================================================================

# ---- vòng lặp chạy BÊN TRONG container (ash của curlimages/curl, bash của clickhouse-server) ----
read -r -d '' FT_READ_LOOP <<'EOF' || true
U=$(tr -d '\r\n' </ft_s/u); P=$(tr -d '\r\n' </ft_s/p)
while :; do
  rm -f /tmp/body
  r=$(curl -s -m 3 -o /tmp/body -w '%{http_code}|%{remote_ip}|%{time_total}' \
        -H "X-ClickHouse-User: $U" -H "X-ClickHouse-Key: $P" \
        "http://$HOST:$PORT/?query=SELECT%20hostName()")
  rc=$?
  code=${r%%|*}; rest=${r#*|}; ip=${rest%%|*}; tt=${rest#*|}
  body=$(head -c 160 /tmp/body 2>/dev/null | tr '\n\r\t' '   ')
  if [ "$code" = 200 ]; then
    echo "$(date +%s) OK $body via=$ip t=${tt}s"
  else
    echo "$(date +%s) FAIL http=$code curl=$rc via=${ip:--} $body"
  fi
  sleep 1
done
EOF

read -r -d '' FT_WRITE_LOOP <<'EOF' || true
U=$(tr -d '\r\n' </ft_s/u); P=$(tr -d '\r\n' </ft_s/p)
seq=$(( $(date +%s) * 1000 ))          # khởi động lại container vẫn không trùng seq
while :; do
  seq=$((seq + 1)); t0=$(date +%s%3N)
  if err=$(clickhouse-client --host "$HOST" --user "$U" --password "$P" \
             --connect_timeout=2 --receive_timeout=10 --send_timeout=10 \
             -q "INSERT INTO ft_test.probe (ts, run, seq, writer) VALUES (now64(3), '$RUN', $seq, '$HOST')" 2>&1); then
    echo "$(date +%s) OK seq=$seq ms=$(( $(date +%s%3N) - t0 ))"
  else
    echo "$(date +%s) FAIL seq=$seq $(printf '%s' "$err" | tr '\n\r\t' '   ' | cut -c1-200)"
  fi
  sleep 1
done
EOF

# ---------------------------------------------------------------- probe đọc/ghi
ft_probes() {
  case "${1:-}" in
    start) ft_probes_start ;;
    stop)  ft_probes_stop ;;
    logs)  ft_probes_logs "${2:-read}" "${3:-20}" ;;
    *)     die "Cách dùng: ./ft.sh probes start|stop|logs [read|write] [số dòng]" ;;
  esac
}

ft_probes_start() {
  need_manager; need_secrets
  hdr "Khởi động probe (lượt ${RUN_ID})"
  _start_probe ft-read  "${FT_CURL_IMAGE}" sh   "${FT_READ_LOOP}"  -e HOST="${FT_CH_READ}" -e PORT=8123
  _start_probe ft-write "${FT_CH_IMAGE}"   bash "${FT_WRITE_LOOP}" -e HOST="${FT_CH_WRITE}" -e RUN="${RUN_ID}"
  info "Xem trực tiếp: ./ft.sh watch   (Ctrl+C để thoát, probe vẫn chạy)"
}

_start_probe() {   # _start_probe <tên> <image> <shell> <script> [cờ docker run...]
  local name="$1" image="$2" shell="$3" script="$4"; shift 4
  if [ -n "$(docker ps -q -f "name=^${name}$")" ]; then info "${name} đang chạy, giữ nguyên"; return 0; fi
  _save_container_logs "${name}" "probe_${name#ft-}"
  docker run -d --name "${name}" --label ft=probe --restart unless-stopped --user 0:0 \
    --network "${FT_CH_NET}" -e TZ=Asia/Ho_Chi_Minh \
    -v "${FT_SECRETS_DIR}/clickhouse_admin_username.txt:/ft_s/u:ro" \
    -v "${FT_SECRETS_DIR}/clickhouse_admin_password.txt:/ft_s/p:ro" \
    "$@" --entrypoint "${shell}" "${image}" -c "${script}" >/dev/null \
    && info "${name}: đã chạy" || warn "${name}: không khởi động được"
}

ft_probes_stop() {
  local n
  for n in ft-read ft-write; do
    if docker ps -a -q -f "name=^${n}$" | grep -q .; then
      _save_container_logs "${n}" "probe_${n#ft-}"
      info "${n}: đã dừng, log lưu trong results/${RUN_ID}/"
    fi
  done
}

# Lưu log của container (nếu có) vào results/<run>/<tiền tố>_<epoch>.log rồi xoá container.
_save_container_logs() {
  local name="$1" prefix="$2"
  docker ps -a -q -f "name=^${name}$" | grep -q . || return 0
  docker logs "${name}" > "${RUN_DIR}/${prefix}_$(date +%s).log" 2>/dev/null
  docker rm -f "${name}" >/dev/null 2>&1
}

ft_probes_logs() {   # in N dòng cuối, đổi epoch sang giờ
  local probe="$1" n="$2"
  _probe_lines "${probe}" | tail -n "${n}" | _pretty "${probe}"
}

# Theo dõi trực tiếp cả 2 probe (Ctrl+C thoát; probe vẫn chạy nền)
ft_watch() {
  need_manager
  _follow() { docker logs -f --tail "${2:-3}" "ft-$1" 2>/dev/null | _pretty "$1"; }
  _follow read & _follow write & wait
}

_pretty() {   # stdin: "<epoch> <OK|FAIL> <chi tiết>" -> "<nhãn> HH:MM:SS OK|FAIL chi tiết"
  local label="$1" e st rest
  while read -r e st rest; do
    if [[ "${e}" =~ ^[0-9]+$ ]]; then printf '%-6s %(%H:%M:%S)T  %-4s %s\n' "${label}" "${e}" "${st}" "${rest}"
    else printf '%-6s %s %s %s\n' "${label}" "${e}" "${st}" "${rest}"; fi
  done
}

# ---------------------------------------------------------------- probe web (chạy trên LAPTOP)
# ./ft.sh web <IP_nginx-1> [IP_nginx-2 ...]   -> results/<run>/web_<ip>.log, Ctrl+C để dừng
ft_web() {
  [ $# -ge 1 ] || die "Cách dùng: ./ft.sh web <IP_nginx-1> [IP_nginx-2]   (IP public của máy nginx, cổng 80)"
  command -v curl >/dev/null || die "cần curl"
  local ip
  info "Đo http://<ip>/_stcore/health mỗi giây (nginx -> dashboard). Ctrl+C để dừng. Log: results/${RUN_ID}/web_*.log"
  for ip in "$@"; do _web_loop "${ip}" & done
  wait
}

_web_loop() {
  local ip="$1" f r code tt line
  f="${RUN_DIR}/web_${ip//[^A-Za-z0-9.]/_}.log"
  while :; do
    r="$(curl -s -m 3 -o /dev/null -w '%{http_code}|%{time_total}' "http://${ip}/_stcore/health")"
    code="${r%%|*}"; tt="${r#*|}"
    if [ "${code}" = 200 ]; then line="$(date +%s) OK http=200 t=${tt}s"
    else line="$(date +%s) FAIL http=${code:-000} t=${tt}s"; fi
    printf '%s\n' "${line}" >> "${f}"
    printf '%-16s %(%H:%M:%S)T  %s\n' "${ip}" "${line%% *}" "${line#* }"
    sleep 1
  done
}

# ---------------------------------------------------------------- tải Kafka
# ./ft.sh kafka-load [topic] [số bản ghi] [msg/s]   (mặc định ft_probe 60000 100 = 10 phút)
# Producer acks=all + idempotent; số đã xác nhận đọc từ dòng tổng kết của perf-test.
ft_kafka_load() {
  need_manager
  local topic="${1:-${FT_PROBE_TOPIC}}" n="${2:-60000}" rate="${3:-100}" name start
  name="ft-kload-${topic}"
  [ -z "$(docker ps -q -f "name=^${name}$")" ] || die "${name} đang chạy (xem: ./ft.sh kafka-check ${topic})"
  _save_container_logs "${name}" "kload_${topic}"
  start="$(kafka_end_offsets "${topic}")" || die "không đọc được offset của ${topic} (đã ./ft.sh setup chưa?)"
  printf 'start_epoch=%s\ntopic=%s\nrecords=%s\nrate=%s\nstart_offset=%s\n' \
    "$(date +%s)" "${topic}" "${n}" "${rate}" "${start}" > "${RUN_DIR}/kload_${topic}.meta"
  docker run -d --name "${name}" --label ft=kload --network "${FT_KAFKA_NET}" "${FT_KAFKA_IMAGE}" \
    /opt/kafka/bin/kafka-producer-perf-test.sh --topic "${topic}" --num-records "${n}" \
    --throughput "${rate}" --record-size 200 \
    --producer-props "bootstrap.servers=${FT_BOOT}" acks=all enable.idempotence=true linger.ms=5 \
      delivery.timeout.ms=120000 request.timeout.ms=15000 >/dev/null || die "không chạy được perf-test"
  mark "kafka-load ${topic} ${n} bản ghi @ ${rate}/s"
  info "Chạy khoảng $(( n / rate )) s. Theo dõi: docker logs -f ${name} ; kiểm tra: ./ft.sh kafka-check ${topic}"
}
