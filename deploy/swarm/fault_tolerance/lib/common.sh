# shellcheck shell=bash
# =============================================================================
# lib/common.sh - cấu hình + hàm dùng chung của ft.sh (được source, không chạy riêng).
# Mọi biến FT_* đổi được bằng biến môi trường trước khi gọi ft.sh,
# ví dụ: FT_CH_WRITE=clickhouse-2 ./ft.sh probes start
# =============================================================================

FT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"     # deploy/swarm/fault_tolerance
SWARM_DIR="$(cd "${FT_DIR}/.." && pwd)"                         # deploy/swarm

# env/stack.env: STACK_NAME, *_IMAGE, EFS_ROOT, SPARK_NET_SUBNET_PREFIX (không có thì dùng mặc định bên dưới)
if [ -f "${SWARM_DIR}/env/stack.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "${SWARM_DIR}/env/stack.env"
  set +a
fi

STACK="${STACK_NAME:-ecom}"

# ---- image ----
FT_KAFKA_IMAGE="${FT_KAFKA_IMAGE:-${KAFKA_IMAGE:-apache/kafka:4.4.0-rc4}}"
FT_CH_IMAGE="${FT_CH_IMAGE:-${CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:26.7}}"
FT_SPARK_IMAGE="${FT_SPARK_IMAGE:-${SPARK_IMAGE:-}}"
FT_CURL_IMAGE="${FT_CURL_IMAGE:-curlimages/curl:latest}"
FT_BUSYBOX_IMAGE="${FT_BUSYBOX_IMAGE:-busybox:latest}"
FT_DOCKER_CLI_IMAGE="${FT_DOCKER_CLI_IMAGE:-docker:cli}"

# ---- mạng overlay + địa chỉ trong cụm (khớp deploy-compose.yml) ----
FT_KAFKA_NET="${FT_KAFKA_NET:-kafka-net}"
FT_CH_NET="${FT_CH_NET:-clickhouse-net}"
FT_SPARK_NET="${FT_SPARK_NET:-spark-net}"
FT_BOOT="${FT_BOOT:-kafka-1:9093,kafka-2:9093,kafka-3:9093}"
FT_CH_HOSTS="${FT_CH_HOSTS:-clickhouse-1 clickhouse-2 clickhouse-3}"
FT_CH_WRITE="${FT_CH_WRITE:-clickhouse-1}"     # đường ghi của Spark/ETL
FT_CH_READ="${FT_CH_READ:-haproxy}"            # đường đọc của dashboard (alias của haproxy-1|2)
FT_KEEPERS="${FT_KEEPERS:-keeper-1 keeper-2 keeper-3}"

# ---- dữ liệu thử (tách khỏi pipeline): database ft_test, 2 topic ----
FT_PROBE_TOPIC="${FT_PROBE_TOPIC:-ft_probe}"
FT_STREAM_TOPIC="${FT_STREAM_TOPIC:-ft_stream}"
FT_PARTITIONS="${FT_PARTITIONS:-6}"
FT_RF="${FT_RF:-3}"
FT_MIN_ISR="${FT_MIN_ISR:-2}"

# ---- secret + EFS ----
FT_SECRETS_DIR="${FT_SECRETS_DIR:-${SWARM_DIR}/secrets}"
FT_EFS_DIR="${FT_EFS_DIR:-${EFS_ROOT:-/mnt/efs/ecom}/spark/checkpoints/_ft}"   # trên host manager
FT_EFS_IN_CONTAINER="/opt/spark/checkpoints/_ft"                                # cùng thư mục, nhìn từ container Spark
FT_SPARK_UID="${FT_SPARK_UID:-185}"
FT_SPARK_NET_PREFIX="${FT_SPARK_NET_PREFIX:-${SPARK_NET_SUBNET_PREFIX:-10.77.0.}}"

RESULTS_DIR="${FT_DIR}/results"
RUN_ID=""
RUN_DIR=""

# ---------------------------------------------------------------- in ấn
hdr()  { printf '\n== %s\n' "$*"; }
info() { printf '  • %s\n' "$*"; }
warn() { printf '  !! %s\n' "$*" >&2; }
die()  { printf 'LỖI: %s\n' "$*" >&2; exit 1; }

fmt_time() { printf '%(%H:%M:%S)T' "$1"; }          # epoch -> giờ máy (không gọi date, nhanh)
fmt_dt()   { printf '%(%Y-%m-%d %H:%M:%S)T' "$1"; }

# Căn cột cho dữ liệu tách bằng TAB (không phụ thuộc lệnh `column`)
table() {
  awk -F'\t' '
    { for (i = 1; i <= NF; i++) { c[NR, i] = $i; if (length($i) > w[i]) w[i] = length($i) }
      if (NF > nf) nf = NF; n = NR }
    END { for (r = 1; r <= n; r++) { line = "  "
            for (i = 1; i <= nf; i++) line = line sprintf("%-" (w[i] + 2) "s", c[r, i])
            sub(/ +$/, "", line); print line } }'
}

# ---------------------------------------------------------------- điều kiện
need_manager() {
  docker node ls >/dev/null 2>&1 || die "Lệnh này phải chạy trên một manager của Swarm (docker node ls lỗi)."
}
need_secrets() {
  [ -s "${FT_SECRETS_DIR}/clickhouse_admin_username.txt" ] && [ -s "${FT_SECRETS_DIR}/clickhouse_admin_password.txt" ] \
    || die "Thiếu ${FT_SECRETS_DIR}/clickhouse_admin_{username,password}.txt (cùng file deploy.sh dùng)."
}

# ---------------------------------------------------------------- lượt thử + mốc thời gian
# Lượt thử = 1 thư mục results/<RUN_ID>/ ; RUN_ID lưu ở results/.current cho tới khi cleanup.
ensure_run() {
  mkdir -p "${RESULTS_DIR}"
  RUN_ID="$(cat "${RESULTS_DIR}/.current" 2>/dev/null || true)"
  if [ -z "${RUN_ID}" ]; then
    RUN_ID="ft_$(date +%Y%m%d_%H%M%S)"
    echo "${RUN_ID}" > "${RESULTS_DIR}/.current"
    info "Lượt thử mới: ${RUN_ID} (kết quả: results/${RUN_ID}/)"
  fi
  RUN_DIR="${RESULTS_DIR}/${RUN_ID}"
  mkdir -p "${RUN_DIR}"
}

current_test() { cat "${RUN_DIR}/.current_test" 2>/dev/null || true; }

# mark_at <epoch> <nhãn...> : ghi mốc vào marks.log, tự thêm mã ca đang chạy (FT-xx) vào đầu nhãn
mark_at() {
  local e="$1"; shift
  local t label="$*"
  t="$(current_test)"
  if [ -n "${t}" ]; then case "${label}" in "${t} "*) ;; *) label="${t} ${label}" ;; esac; fi
  printf '%s %s\n' "${e}" "${label}" >> "${RUN_DIR}/marks.log"
  printf '  ⏱  %s  %s\n' "$(fmt_time "${e}")" "${label}"
}
mark() { mark_at "$(date +%s)" "$@"; }

# ---------------------------------------------------------------- Swarm
svc() { printf '%s_%s' "${STACK}" "$1"; }
svc_exists() { docker service inspect "$(svc "$1")" >/dev/null 2>&1 || die "Không có service $(svc "$1")"; }
svc_node() {   # node đang chạy task (desired-state running) của service
  docker service ps "$(svc "$1")" --filter desired-state=running --format '{{.Node}}' 2>/dev/null | head -1
}

# Chờ một service kiểu job (replicated-job / global-job) chạy xong.
# Trả 0 nếu mọi task Complete, 1 nếu có task lỗi, 2 nếu hết giờ.
wait_service_done() {
  local name="$1" limit="${2:-120}" i states
  for ((i = 0; i < limit; i += 2)); do
    states="$(docker service ps "${name}" --format '{{.CurrentState}}' 2>/dev/null)"
    if [ -n "${states}" ] && ! printf '%s\n' "${states}" | grep -qvE '^(Complete|Failed|Rejected|Shutdown)'; then
      if printf '%s\n' "${states}" | grep -qvE '^Complete'; then return 1; fi
      return 0
    fi
    sleep 2
  done
  return 2
}

# ---------------------------------------------------------------- ClickHouse
# clickhouse-client trong container tạm gắn clickhouse-net; user/mật khẩu đọc từ secrets/ (mount read-only),
# không nằm trên dòng lệnh của host.
#   ch_q <host> [tham số clickhouse-client...]       (không đọc stdin)
#   ch_i <host> [tham số...] < file.sql              (chuyển stdin vào)
_ch_run() {
  local stdin_flag="$1" host="$2"; shift 2
  # shellcheck disable=SC2016
  docker run --rm ${stdin_flag} --network "${FT_CH_NET}" \
    -e FT_RECV_TIMEOUT="${FT_RECV_TIMEOUT:-60}" \
    -v "${FT_SECRETS_DIR}/clickhouse_admin_username.txt:/ft_s/u:ro" \
    -v "${FT_SECRETS_DIR}/clickhouse_admin_password.txt:/ft_s/p:ro" \
    --entrypoint bash "${FT_CH_IMAGE}" -c \
    'h="$1"; shift; exec clickhouse-client --host "$h" --user "$(tr -d "\r\n" </ft_s/u)" --password "$(tr -d "\r\n" </ft_s/p)" --connect_timeout=3 --receive_timeout="$FT_RECV_TIMEOUT" --send_timeout=30 "$@"' \
    ft "${host}" "$@"
}
ch_q() { _ch_run "" "$@"; }
ch_i() { _ch_run "-i" "$@"; }

# ---------------------------------------------------------------- Kafka
# Công cụ Kafka trong container tạm gắn kafka-net (listener INTERNAL :9093). timeout để không treo khi mất quorum.
kafka_run() { timeout "${FT_KAFKA_TIMEOUT:-120}" docker run --rm --network "${FT_KAFKA_NET}" "${FT_KAFKA_IMAGE}" "$@"; }
kbin() { local tool="$1"; shift; kafka_run "/opt/kafka/bin/${tool}.sh" "$@"; }

kafka_end_offsets() {   # tổng end offset (latest) của mọi partition trong topic
  local out
  out="$(kbin kafka-get-offsets --bootstrap-server "${FT_BOOT}" --topic "$1" 2>&1)" || { printf '%s\n' "${out}" >&2; return 1; }
  printf '%s\n' "${out}" | awk -F: 'NF >= 3 && $NF ~ /^[0-9]+$/ { s += $NF; n++ } END { if (n) print s; else exit 1 }' \
    || { printf 'Không đọc được offset của topic %s: %s\n' "$1" "$(printf '%s' "${out}" | tail -1)" >&2; return 1; }
}
