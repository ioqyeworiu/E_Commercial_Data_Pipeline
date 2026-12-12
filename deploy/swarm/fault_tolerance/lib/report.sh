# shellcheck shell=bash
# =============================================================================
# lib/report.sh - các con số để điền vào phiếu.
#   outage <read|write|web|file> [FT-xx | <từ_epoch> <đến_epoch>] : các khoảng FAIL liên tiếp, độ dài, mốc gần nhất
#   kafka-check [topic]  : đã gửi / đã xác nhận / đã lưu trong topic -> mất bao nhiêu; leader/ISR
#   ch-compare           : số dòng + checksum 3 replica; so với probe ghi và offset Kafka -> mất / trùng / lệch
#   spark-gaps [host]    : khoảng nghỉ dài nhất giữa các micro-batch của ft_stream
#   collect              : gom log + kết quả vào results/<run>.tar.gz
# =============================================================================

# ---------------------------------------------------------------- dòng log probe
_clean_lines() { grep -aE '^[0-9]{9,} (OK|FAIL)' | sort -s -n -k1,1; }

_probe_lines() {   # mọi dòng của probe read|write trong lượt này: log đã lưu + container đang chạy
  local p="$1"
  { cat "${RUN_DIR}/probe_${p}_"*.log 2>/dev/null; docker logs "ft-${p}" 2>/dev/null; } | _clean_lines
}

# Khung thời gian của 1 ca: từ mốc "<id> BEGIN" (hoặc mốc đầu tiên của ca) tới "<id> END" (hoặc bây giờ)
_test_window() {
  [ -f "${RUN_DIR}/marks.log" ] || return 1
  awk -v id="$1" -v now="$(date +%s)" '
    $2 == id { if (!f) f = $1; l = $1; if ($3 == "BEGIN" && !b) b = $1; if ($3 == "END") e = $1 }
    END { if (!f) exit 1; s = (b ? b : f); t = (e ? e : now); print s, t }' "${RUN_DIR}/marks.log"
}

_marks_between() {
  [ -f "${RUN_DIR}/marks.log" ] || return 0
  local e rest
  awk -v a="$1" -v b="$2" '$1 >= a && $1 <= b' "${RUN_DIR}/marks.log" \
    | while read -r e rest; do printf '  %(%H:%M:%S)T  %s\n' "${e}" "${rest}"; done
}

_since_mark() {   # " | sau mốc 'X' N s" cho mốc gần nhất trước epoch
  [ -f "${RUN_DIR}/marks.log" ] || return 0
  awk -v t="$1" '$1 <= t + 1 { e = $1; l = $0; sub(/^[0-9]+ /, "", l) }
    END { if (e != "") printf "  | sau mốc \"%s\" %d s", l, t - e }' "${RUN_DIR}/marks.log"
}

# _outage_report <nhãn> <từ> <đến>   (stdin: dòng probe đã sắp xếp)
# Một khoảng gián đoạn = chuỗi FAIL liên tiếp; kéo dài từ FAIL đầu tới OK đầu tiên sau đó.
_outage_report() {
  local label="$1" from="$2" to="$3" kind a b c d e f dur endtxt
  local n=0 total=0 ok=0 fail=0 hosts=""
  hdr "Gián đoạn: ${label}   [$(fmt_time "${from}") -> $(fmt_time "${to}")]"
  # Phân cách bằng \x1f (không phải TAB): read gộp các TAB liên tiếp nên trường rỗng sẽ bị lệch.
  while IFS=$'\x1f' read -r kind a b c d e f; do
    case "${kind}" in
      W)
        n=$((n + 1))
        if [ "${b}" -gt 0 ]; then dur=$((b - a)); endtxt="$(fmt_time "${b}")"
        else dur=$((to - a)); endtxt="(chưa hồi phục tới $(fmt_time "${to}"))"; fi
        total=$((total + dur))
        printf '  #%d  %s -> %s  = %d s  (%d lần FAIL)%s\n' "${n}" "$(fmt_time "${a}")" "${endtxt}" "${dur}" "${c}" "$(_since_mark "${a}")"
        printf '       lỗi đầu : %s\n       OK trước: %s\n       OK sau  : %s\n' "${d:0:170}" "${e:--}" "${f:--}"
        ;;
      S) ok="${a}"; fail="${b}" ;;
      H) hosts="${hosts:+${hosts}, }${a}=${b}" ;;
    esac
  done < <(awk -v from="${from}" -v to="${to}" '
      BEGIN { OFS = "\037" }
      $1 < from || $1 > to { next }
      { det = $0; sub(/^[0-9]+ [A-Z]+ ?/, "", det) }
      $2 == "FAIL" { nf++; if (!inw) { inw = 1; ws = $1; wn = 0; wfirst = det; wbefore = lastok } wn++; next }
      $2 == "OK"   { no++; if (inw) { print "W", ws, $1, wn, wfirst, wbefore, det; inw = 0 }
                     lastok = det; if (!($3 in v)) nv++; v[$3]++ }
      END { if (inw) print "W", ws, 0, wn, wfirst, wbefore, "-"
            print "S", no + 0, nf + 0
            if (nv > 0 && nv <= 6) for (k in v) print "H", k, v[k] }')
  if [ "${n}" -eq 0 ]; then
    printf '  Không gián đoạn.'
  else
    printf '  Tổng: %d khoảng, %d s gián đoạn.' "${n}" "${total}"
  fi
  printf '  OK %s, FAIL %s%s\n' "${ok}" "${fail}" "${hosts:+  | trả lời bởi: ${hosts}}"
}

ft_outage() {
  local probe="${1:?Cách dùng: ./ft.sh outage <read|write|web|file.log> [FT-xx | <từ_epoch> <đến_epoch>]}"
  local from=0 to f
  to="$(date +%s)"
  if [ $# -ge 3 ]; then from="$2"; to="$3"
  elif [ $# -eq 2 ]; then read -r from to < <(_test_window "$2") || die "không thấy mốc của ca $2 trong results/${RUN_ID}/marks.log"
  fi
  case "${probe}" in
    read|write) _outage_report "${probe}" "${from}" "${to}" < <(_probe_lines "${probe}") ;;
    web)
      ls "${RUN_DIR}"/web_*.log >/dev/null 2>&1 || die "chưa có results/${RUN_ID}/web_*.log (chạy ./ft.sh web trên máy này)"
      for f in "${RUN_DIR}"/web_*.log; do
        _outage_report "web $(basename "${f}" .log | sed 's/^web_//')" "${from}" "${to}" < <(_clean_lines < "${f}")
      done ;;
    *) [ -f "${probe}" ] || die "không có file ${probe}"
       _outage_report "$(basename "${probe}")" "${from}" "${to}" < <(_clean_lines < "${probe}") ;;
  esac
}

# ---------------------------------------------------------------- Kafka
ft_kafka_check() {
  need_manager
  local topic="${1:-${FT_PROBE_TOPIC}}" meta name end start records logs acked errors running stored
  meta="${RUN_DIR}/kload_${topic}.meta"; name="ft-kload-${topic}"
  hdr "Kafka: topic ${topic}"
  end="$(kafka_end_offsets "${topic}")" || return 1
  start="$(sed -n 's/^start_offset=//p' "${meta}" 2>/dev/null)"; start="${start:-0}"
  records="$(sed -n 's/^records=//p' "${meta}" 2>/dev/null)"
  if docker ps -a -q -f "name=^${name}$" | grep -q .; then
    logs="$(docker logs "${name}" 2>&1)"
    running="$(docker inspect -f '{{.State.Running}}' "${name}" 2>/dev/null)"
  else
    logs="$(cat "$(ls -t "${RUN_DIR}/kload_${topic}_"*.log 2>/dev/null | head -1)" 2>/dev/null)"
    running=false
  fi
  acked="$(printf '%s\n' "${logs}" | grep 'records sent' | grep '50th' | tail -1 | awk '{print $1}')"
  errors="$(printf '%s\n' "${logs}" | grep -cE '^(org|java)\.[A-Za-z.]*(Exception|Error)')"
  stored=$((end - start))
  printf '  %-44s %s\n' "Bản ghi yêu cầu gửi (kafka-load)" "${records:-?}" \
                        "Producer báo đã xác nhận (acks=all)" "${acked:-? (perf-test chưa in dòng tổng kết)}" \
                        "Lỗi producer (ước lượng từ log)" "${errors}" \
                        "Thực có trong topic (end offset - lúc bắt đầu)" "${stored}"
  if [ "${running}" = true ]; then
    warn "kafka-load vẫn đang chạy: số liệu tạm, chạy lại kafka-check khi xong (docker logs -f ${name})"
  elif [ -n "${acked}" ]; then
    if [ "${stored}" -lt "${acked}" ]; then
      warn "MẤT $((acked - stored)) bản ghi ĐÃ được xác nhận"
    else
      info "Không mất bản ghi đã xác nhận. Thừa $((stored - acked)) (ghi vào nhưng producer báo lỗi/timeout, hoặc trùng)."
    fi
  fi
  hdr "Leader / ISR từng partition"
  kbin kafka-topics --bootstrap-server "${FT_BOOT}" --describe --topic "${topic}" 2>&1 | awk '
    /Partition:/ { for (i = 1; i < NF; i++) { if ($i == "Partition:") p = $(i+1); if ($i == "Leader:") l = $(i+1)
                                              if ($i == "Replicas:") r = $(i+1); if ($i == "Isr:") s = $(i+1) }
                   printf "  partition %s  leader=%s  replicas=%s  isr=%s%s\n", p, l, r, s,
                          (split(s, x, ",") < split(r, y, ",") ? "   <- thiếu ISR" : "") }
    /Exception|Error/ { print "  " $0 }'
}

# ---------------------------------------------------------------- ClickHouse
ft_ch_compare() {
  need_manager; need_secrets
  local h out tsv ok fail stream_end
  hdr "Chờ replica đồng bộ (SYSTEM SYNC REPLICA, tối đa ~60 s mỗi bảng)"
  for h in ${FT_CH_HOSTS}; do
    if FT_RECV_TIMEOUT=70 ch_q "${h}" --multiquery -q "SYSTEM SYNC REPLICA ft_test.probe; SYSTEM SYNC REPLICA ft_test.spark_sink" >/dev/null 2>&1
    then info "${h}: đã đồng bộ"; else warn "${h}: chưa đồng bộ (down hoặc đang bắt kịp)"; fi
  done

  hdr "Dữ liệu thử trên từng replica (lượt ${RUN_ID})"
  tsv="$(for h in ${FT_CH_HOSTS}; do
           if out="$(ch_i "${h}" --param_run="${RUN_ID}" < "${FT_DIR}/sql/compare.sql" 2>&1)"; then printf '%s\n' "${out}"
           else printf '%s\tLỖI: %s\n' "${h}" "$(printf '%s' "${out}" | grep -m1 -oE 'Code: [0-9]+[^.]*|Connection refused|Not found address[^.]*' | cut -c1-60)"; fi
         done)"
  { printf 'REPLICA\tPROBE_ROWS\tPROBE_UNIQ\tPROBE_HASH\tSINK_ROWS\tSINK_UNIQ\tSINK_HASH\n'; printf '%s\n' "${tsv}"; } | table

  ok="$(_probe_lines write | awk '$2 == "OK"' | wc -l | tr -d ' ')"
  fail="$(_probe_lines write | awk '$2 == "FAIL"' | wc -l | tr -d ' ')"
  stream_end="$(kafka_end_offsets "${FT_STREAM_TOPIC}" 2>/dev/null || echo '?')"

  hdr "Kết luận"
  printf '%s\n' "${tsv}" | awk -F'\t' -v ok="${ok}" -v fail="${fail}" -v kend="${stream_end}" '
    NF >= 7 && $2 ~ /^[0-9]+$/ {
      n++; key = $3 "/" $4 "/" $6 "/" $7; if (!(key in seen)) { seen[key] = 1; distinct++ }
      if (!pr) { pr = $2; pu = $3; sr = $5; su = $6; ref = $1 } }
    END {
      if (!n) { print "  !! không đọc được replica nào"; exit }
      printf "  • Replica đọc được: %d/3. Dữ liệu giữa các replica: %s\n", n, (distinct == 1 ? "KHỚP" : "LỆCH (" distinct " phiên bản khác nhau)")
      printf "  • ft-write: %d lần OK, %d lần FAIL. Trên %s: %d dòng, %d seq khác nhau.\n", ok, fail, ref, pr, pu
      if (ok > pu)      printf "    !! MẤT %d dòng đã báo OK\n", ok - pu
      else              printf "    Không mất dòng đã báo OK. Thừa %d (INSERT báo lỗi/timeout nhưng thực ra đã ghi).\n", pu - ok
      if (pr > pu)      printf "    !! %d dòng trùng seq\n", pr - pu
      if (su > 0 || sr > 0) {
        printf "  • ft_stream: %d dòng, %d (partition,offset) khác nhau => trùng %d\n", sr, su, sr - su
        if (kend ~ /^[0-9]+$/) printf "    Topic %s có %d bản ghi => chưa ghi / mất %d (nếu job đã dừng và đọc hết)\n", "ft_stream", kend, kend - su
      } }'
}

ft_spark_gaps() {
  need_manager; need_secrets
  local h="${1:-clickhouse-2}"
  hdr "Spark ft_stream: các lần ghi micro-batch (đọc trên ${h})"
  ch_i "${h}" --multiquery < "${FT_DIR}/sql/spark_gaps.sql"
}

# ---------------------------------------------------------------- gom kết quả
ft_collect() {
  local n c
  hdr "Gom kết quả lượt ${RUN_ID}"
  for n in ft-read ft-write; do
    docker ps -a -q -f "name=^${n}$" 2>/dev/null | grep -q . && docker logs "${n}" > "${RUN_DIR}/live_${n}.log" 2>/dev/null
  done
  for c in $(docker ps -a --filter label=ft=kload --format '{{.Names}}' 2>/dev/null); do
    docker logs "${c}" > "${RUN_DIR}/live_${c}.log" 2>&1
  done
  if [ -d "${FT_EFS_DIR}/logs" ]; then
    mkdir -p "${RUN_DIR}/spark_logs"
    cp "${FT_EFS_DIR}"/logs/*.log "${RUN_DIR}/spark_logs/" 2>/dev/null || true
  fi
  tar -czf "${RESULTS_DIR}/${RUN_ID}.tar.gz" -C "${RESULTS_DIR}" "${RUN_ID}"
  info "Đã lưu: ${RESULTS_DIR}/${RUN_ID}.tar.gz"
  info "Chép về máy:  scp <user>@<manager>:${RESULTS_DIR}/${RUN_ID}.tar.gz ."
}
