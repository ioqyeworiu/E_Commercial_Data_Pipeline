# shellcheck shell=bash
# =============================================================================
# lib/status.sh - ảnh chụp sức khoẻ cụm, chạy trước/sau mỗi ca thử.
#   ./ft.sh status                      # tất cả
#   ./ft.sh status ch haproxy           # chỉ vài phần: swarm kafka keeper ch haproxy spark
# Mỗi lần chạy lưu thêm 1 file trong results/<run>/status/ (begin/end lưu vào results/<run>/<FT-xx>/).
# =============================================================================

ft_status() {
  need_manager
  local parts="${*:-all}" out p
  [ "${parts}" = all ] && parts="swarm kafka keeper ch haproxy spark"
  mkdir -p "${RUN_DIR}/status"
  out="${FT_STATUS_OUT:-${RUN_DIR}/status/$(date +%Y%m%d_%H%M%S).log}"
  {
    printf '# status %s | lượt %s | ca %s\n' "$(date '+%F %T')" "${RUN_ID}" "$(current_test)"
    for p in ${parts}; do
      case "${p}" in
        swarm)   st_swarm ;;
        kafka)   st_kafka ;;
        keeper)  st_keeper ;;
        ch)      st_ch ;;
        haproxy) st_haproxy ;;
        spark)   st_spark ;;
        *)       warn "phần không rõ: ${p} (swarm kafka keeper ch haproxy spark)" ;;
      esac
    done
  } 2>&1 | tee "${out}"
}

st_swarm() {
  hdr "Swarm: node"
  {
    printf 'ROLE\tHOSTNAME\tSTATE\tADDR\tAVAIL\tMANAGER\n'
    docker node ls -q | xargs docker node inspect --format \
      '{{index .Spec.Labels "role"}}{{"\t"}}{{.Description.Hostname}}{{"\t"}}{{.Status.State}}{{"\t"}}{{.Status.Addr}}{{"\t"}}{{.Spec.Availability}}{{"\t"}}{{if .ManagerStatus}}{{if .ManagerStatus.Leader}}LEADER{{else}}{{.ManagerStatus.Reachability}}{{end}}{{else}}-{{end}}' \
      | sort
  } | table

  hdr "Swarm: service của stack ${STACK}"
  docker stack services "${STACK}" --format '{{.Name}}\t{{.Replicas}}' | sort | awk -F'\t' '
    { split($2, a, "/"); n = a[1] + 0; m = a[2] + 0; tot++
      if (n == m && m > 0) ok++; else { bad++; printf "  !! %-28s %s\n", $1, $2 } }
    END { printf "  %d/%d service đủ bản chạy%s\n", ok, tot, (bad ? "" : "  ✓") }'
  docker stack ps "${STACK}" --filter desired-state=running \
    --format '{{.Name}}\t{{.Node}}\t{{.CurrentState}}\t{{.Error}}' 2>/dev/null \
    | awk -F'\t' '$3 !~ /^Running/ { printf "  !! task %s trên %s: %s %s\n", $1, $2, $3, $4 }'
}

st_kafka() {
  hdr "Kafka: quorum KRaft + partition"
  # shellcheck disable=SC2016
  kafka_run sh -c '
    B="$1"; K=/opt/kafka/bin
    $K/kafka-metadata-quorum.sh --bootstrap-server "$B" describe --status 2>&1 \
      | grep -E "^(LeaderId|LeaderEpoch|HighWatermark|MaxFollowerLag|CurrentVoters|CurrentObservers|Exception|Error)" \
      | cut -c1-160 | sed "s/^/  /"
    urp=$($K/kafka-topics.sh --bootstrap-server "$B" --describe --under-replicated-partitions 2>/dev/null)
    una=$($K/kafka-topics.sh --bootstrap-server "$B" --describe --unavailable-partitions 2>/dev/null)
    echo "  under-replicated partitions: $(printf "%s\n" "$urp" | grep -c "Partition:")   unavailable partitions: $(printf "%s\n" "$una" | grep -c "Partition:")"
    printf "%s\n" "$urp" | grep "Partition:" | head -6 | tr "\t" " " | sed "s/^ */    /"
  ' sh "${FT_BOOT}" || warn "không lấy được trạng thái Kafka (mất quorum, hoặc cả 3 broker không trả lời)"
}

st_keeper() {
  hdr "ClickHouse Keeper (mntr, cổng 9181)"
  local sh_script
  read -r -d '' sh_script <<'EOF' || true
for k in "$@"; do
  r=$(echo mntr | nc -w 2 "$k" 9181 2>&1)
  st=$(echo "$r" | awk '$1=="zk_server_state"{print $2}')
  if [ -z "$st" ]; then
    echo "  $k: KHÔNG TRẢ LỜI ($(echo "$r" | head -1 | cut -c1-70)) - down, đang khởi động hoặc mất quorum"
  else
    fo=$(echo "$r" | awk '$1=="zk_synced_followers"{print $2}')
    zn=$(echo "$r" | awk '$1=="zk_znode_count"{print $2}')
    lat=$(echo "$r" | awk '$1=="zk_avg_latency"{print $2}')
    echo "  $k: $st${fo:+ (follower đồng bộ: $fo)}  znode=$zn  avg_latency=${lat}ms"
  fi
done
EOF
  # shellcheck disable=SC2086
  docker run --rm --network "${FT_CH_NET}" "${FT_BUSYBOX_IMAGE}" sh -c "${sh_script}" sh ${FT_KEEPERS}
}

st_ch() {
  hdr "ClickHouse: replica"
  local h out err
  {
    printf 'HOST\tUPTIME_S\tDATABASES\tREPL_TABLES\tREADONLY\tMAX_DELAY_S\tQUEUE\tKEEPER\n'
    for h in ${FT_CH_HOSTS}; do
      if out="$(FT_RECV_TIMEOUT=15 ch_i "${h}" < "${FT_DIR}/sql/status_replica.sql" 2>&1)"; then
        printf '%s\n' "${out}"
      else
        err="$(printf '%s\n' "${out}" | grep -m1 -oE '(Code: [0-9]+[^.]*|Connection refused|Name or service not known|Not found address of host|Timeout[^.]*|readonly[^.]*)' | cut -c1-70)"
        printf '%s\tKHÔNG KẾT NỐI: %s\n' "${h}" "${err:-$(printf '%s' "${out}" | tail -1 | cut -c1-70)}"
      fi
    done
  } | table
  info "READONLY > 0: bảng Replicated mất Keeper (không ghi được). QUEUE/MAX_DELAY_S > 0: replica đang bắt kịp."
  out="$(FT_RECV_TIMEOUT=15 ch_q "${FT_CH_WRITE}" -q "SELECT arrayStringConcat(groupArray(concat(engine, '=', toString(c))), '  ') FROM (SELECT engine, count() AS c FROM system.tables WHERE database = 'ecommercial_warehouse' GROUP BY engine ORDER BY engine)" 2>/dev/null)"
  info "Bảng ecommercial_warehouse trên ${FT_CH_WRITE} theo engine: ${out:-(chưa có bảng hoặc không kết nối được)}"
}

st_haproxy() {
  hdr "haproxy: alias DNS 'haproxy' trên ${FT_CH_NET}"
  local ips s vip
  ips="$(docker run --rm --network "${FT_CH_NET}" "${FT_BUSYBOX_IMAGE}" nslookup haproxy 2>&1 \
         | awk '/^Address/ && $NF !~ /^127\.0\.0\.11/ { print $NF }' | sort -u | tr '\n' ' ')"
  info "haproxy phân giải ra: ${ips:-(không phân giải được)}"
  for s in haproxy-1 haproxy-2; do
    vip="$(docker service inspect "$(svc "${s}")" --format '{{range .Endpoint.VirtualIPs}}{{.Addr}} {{end}}' 2>/dev/null)"
    info "${s}: VIP ${vip:-?}  bản chạy $(docker service ls --filter "name=$(svc "${s}")" --format '{{.Replicas}}' 2>/dev/null | head -1)"
  done
  for s in haproxy-1 haproxy-2; do
    docker service logs --since 30m --timestamps "$(svc "${s}")" 2>&1 \
      | grep -E 'clickhouse_read/ch[0-9]' | tail -3 | cut -c1-170 | sed "s/^/  [${s}] /"
  done
}

st_spark() {
  hdr "Spark"
  local node json
  node="$(svc_node spark-master)"
  info "spark-master đang ở node: ${node:-(không có task chạy)}"
  json="$(docker run --rm --network "${FT_SPARK_NET}" "${FT_CURL_IMAGE}" -s -m 5 http://spark-master:8080/json/ 2>&1)"
  if ! printf '%s' "${json}" | grep -q '"status"'; then
    warn "không đọc được UI master (spark-master:8080): $(printf '%s' "${json}" | head -1 | cut -c1-80)"
    return 0
  fi
  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "${json}" | python3 -c '
import json, sys
d = json.load(sys.stdin)
alive = [w for w in d.get("workers", []) if w.get("state") == "ALIVE"]
apps = [a.get("name", "?") + "(" + str(a.get("cores", "?")) + " core)" for a in d.get("activeapps", [])]
print("  • master: %s | worker ALIVE: %d (%s) | core đang dùng: %s/%s | app đang chạy: %s" % (
    d.get("status"), len(alive), " ".join(w.get("host", "?") for w in alive),
    d.get("coresused", "?"), d.get("cores", "?"), " ".join(apps) or "(không)"))'
  else
    info "master: $(printf '%s' "${json}" | grep -oE '"status" *: *"[A-Z_]+"' | tail -1) | worker ALIVE: $(printf '%s' "${json}" | grep -cE '"state" *: *"ALIVE"')"
  fi
}
