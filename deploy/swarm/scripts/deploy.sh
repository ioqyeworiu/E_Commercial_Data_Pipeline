#!/usr/bin/env bash
# =============================================================================
# deploy.sh - CHẠY TRÊN MANAGER, từ bất kỳ thư mục nào.
# Nạp env/stack.env + env/resources.env (để nội suy ${VAR}) rồi render compose và đẩy vào Swarm:
#
#   ./deploy.sh            # deploy / cập nhật stack (trước đó kiểm tra cluster.id Kafka trên storage-1..3)
#   SKIP_KAFKA_ID_CHECK=1 ./deploy.sh   # bỏ qua bước kiểm tra đó
#   ./deploy.sh config     # chỉ in compose đã render (kiểm tra, không deploy)
#   ./deploy.sh rm         # gỡ stack (KHÔNG xoá dữ liệu bind mount)
#
# Vì sao phải chạy qua script: `docker stack deploy` chỉ nội suy ${VAR} từ biến môi trường
# của shell, không tự đọc env/stack.env, env/resources.env. Script `set -a` nạp 2 file đó rồi
# gọi thẳng `docker stack deploy -c deploy-compose.yml`.
# KHÔNG dùng `docker compose config | docker stack deploy -c -`: compose chuẩn hoá cpus thành số
# (stack báo "cpus: must be a string"), published thành chuỗi và thêm khoá `name:`.
#
# Kiểm tra trước khi chạy: nhãn node đủ (01), thư mục trên từng máy (00), EFS (05),
# secrets/*.txt tạo từ *.template, đã build + push image dashboard (04) và spark (06)
# và điền <REGISTRY> trong env/stack.env.
# =============================================================================
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${HERE}"

set -a
# shellcheck disable=SC1091
. ./env/stack.env
. ./env/resources.env
set +a

STACK="${STACK_NAME:-ecom}"
cmd="${1:-deploy}"

# --- kiểm tra tối thiểu ---
# Mọi biến khai báo trong 2 file env phải có giá trị (docker stack không luôn báo lỗi với ${VAR:?},
# ví dụ KAFKA_HEAP thiếu thì nó render "-Xms -Xmx" mà không dừng).
missing=""
for v in $(grep -hoE '^[A-Z_][A-Z0-9_]*=' env/stack.env env/resources.env | tr -d '='); do
  [ -n "${!v:-}" ] || missing="${missing} ${v}"
done
[ -z "${missing}" ] || { echo "Biến rỗng trong env/stack.env hoặc env/resources.env:${missing}"; exit 1; }
for f in secrets/clickhouse_admin_username.txt secrets/clickhouse_admin_password.txt; do
  [ -s "$f" ] || { echo "Thiếu $f (tạo từ $f.template)"; exit 1; }
done
if grep -v '^[[:space:]]*#' env/stack.env | grep -q '<REGISTRY>'; then
  echo "Chưa thay <REGISTRY> trong env/stack.env (DASHBOARD_IMAGE, SPARK_IMAGE)"; exit 1
fi

# --- Kafka: CLUSTER_ID trong env phải khớp cluster.id đã format trên đĩa từng máy storage ---
# Kafka đã format ${DATA_ROOT}/kafka/data/meta.properties ở lần chạy đầu. Đổi CLUSTER_ID sau đó thì
# broker chết với "Invalid cluster.id in meta.properties". meta.properties nằm trên máy storage-N,
# nên chạy 1 job Swarm ngắn (image Kafka, đã có sẵn trên máy) gắn vào đúng máy đó để đọc.
# Bỏ qua: SKIP_KAFKA_ID_CHECK=1 ./deploy.sh
check_kafka_cluster_id() {
  local want ids="" i name state out
  want="$(grep -E '^CLUSTER_ID=' env/kafka.common.env | tail -1 | cut -d= -f2- | tr -d '"'"'"'[:space:]')"
  [ -n "${want}" ] || { echo "Thiếu CLUSTER_ID trong env/kafka.common.env"; return 1; }
  echo "Kiểm tra cluster.id Kafka trên storage-1..3 (env: ${want}) ..."
  for i in 1 2 3; do
    name="kafka-idcheck-${i}"
    docker service rm "${name}" >/dev/null 2>&1 || true
    docker service create --detach --quiet --name "${name}" \
      --mode replicated-job --restart-condition none \
      --constraint "node.labels.role==storage-${i}" \
      --mount "type=bind,src=${DATA_ROOT}/kafka/data,dst=/k,readonly" \
      --entrypoint sh "${KAFKA_IMAGE}" \
      -c 'if [ -f /k/meta.properties ]; then grep "^cluster.id=" /k/meta.properties | cut -d= -f2; else echo NONE; fi' \
      >/dev/null
    state=""
    for _ in $(seq 1 60); do        # tối đa ~2 phút (có thể phải pull image)
      state="$(docker service ps "${name}" --format '{{.CurrentState}}' 2>/dev/null | head -1)"
      case "${state}" in Complete*|Failed*|Rejected*) break ;; esac
      sleep 2
    done
    out="$(docker service logs --raw "${name}" 2>/dev/null | tr -d '\r' | grep -v '^$' | tail -1)"
    docker service rm "${name}" >/dev/null 2>&1 || true
    case "${state}" in
      Complete*) ;;
      *) echo "  storage-${i}: không đọc được (${state:-timeout}); kiểm tra ${DATA_ROOT}/kafka/data trên máy đó"; return 1 ;;
    esac
    echo "  storage-${i}: ${out:-?}"
    if [ "${out}" != "NONE" ] && [ "${out}" != "${want}" ]; then
      ids="${ids} storage-${i}=${out}"
    fi
  done
  if [ -n "${ids}" ]; then
    cat <<EOF
LỖI: cluster.id trên đĩa khác CLUSTER_ID trong env/kafka.common.env (${want}):${ids}
Chọn MỘT cách rồi chạy lại:
  A) Trả CLUSTER_ID trong env/kafka.common.env về id trên đĩa (không mất gì).
  B) Kafka chưa có dữ liệu thật: scale kafka-1..3 về 0, xoá ${DATA_ROOT}/kafka/data/* trên cả 3 máy storage,
     chạy lại 00_prepare_hosts.sh ROLE=storage, rồi deploy.
EOF
    return 1
  fi
  echo "OK: cluster.id khớp (hoặc chưa format)."
}

case "${cmd}" in
  config)
    docker stack config -c deploy-compose.yml
    ;;
  deploy)
    if [ "${SKIP_KAFKA_ID_CHECK:-0}" != "1" ]; then check_kafka_cluster_id || exit 1; fi
    docker stack deploy --with-registry-auth --prune -c deploy-compose.yml "${STACK}"
    echo "Theo dõi: docker stack ps ${STACK} ; docker stack services ${STACK}"
    ;;
  rm)
    docker stack rm "${STACK}"
    ;;
  *)
    echo "Usage: $0 [deploy|config|rm]"; exit 1
    ;;
esac
