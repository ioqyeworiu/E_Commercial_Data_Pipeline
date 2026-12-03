#!/usr/bin/env bash
# Khung chạy 1 stage dùng chung cho 30_run_level.sh (lượt r1) và 32_run_opt.sh (lượt thử tối ưu o1).
# Cần các biến của script gọi: L, RUN, LD (thư mục kết quả của mức), BENCH_DB ; source sau lib.sh.

# ---------------------------------------------------------------- sampler CPU / RAM (mỗi ~5 s)
sampler_start() {
  local out="$1/resources.csv"
  echo "ts_ms,container,cpu_pct,mem_usage,win_free_mb" > "$out"
  touch "$1/.sampling"
  ( while [ -f "$1/.sampling" ]; do
      local ts f; ts=$(date +%s%3N); f=$(free_mb)
      docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null \
        | sed "s/^/$ts,/; s/\$/,$f/" >> "$out"
      sleep 3
    done ) &
  SAMPLER_PID=$!
}
sampler_stop() { rm -f "$1/.sampling"; wait "$SAMPLER_PID" 2>/dev/null || true; }

# ---------------------------------------------------------------- xuất số đo ClickHouse của stage
export_ch_logs() {
  local st="$1" d="$2" t0="$3" t1="$4"
  chq0 "SYSTEM FLUSH LOGS" || true
  local w="event_time_microseconds BETWEEN fromUnixTimestamp64Milli($t0) AND fromUnixTimestamp64Milli($t1 + 2000)"
  chq0 "SELECT event_time_microseconds, query_start_time_microseconds, type, query_duration_ms, read_rows, read_bytes,
          written_rows, written_bytes, result_rows, memory_usage, peak_threads_usage,
          ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu_us,
          ProfileEvents['ExternalProcessingUncompressedBytesTotal'] AS spill_bytes,
          ProfileEvents['ExternalSortWritePart'] AS spill_sort_parts, ProfileEvents['ExternalAggregationWritePart'] AS spill_agg_parts,
          log_comment, query_kind, leftUTF8(replaceRegexpAll(query, '\\s+', ' '), 160) AS query_head, exception_code
        FROM system.query_log
        WHERE $w AND type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
          AND (log_comment LIKE 'bench|$RUN|$L|$st|%' OR (log_comment = '' AND has(databases, '$BENCH_DB')))
        ORDER BY event_time_microseconds FORMAT CSVWithNames" > "$d/query_log.csv"
  chq0 "SELECT event_time_microseconds, event_type, table, part_name, rows, size_in_bytes, duration_ms, merge_reason
        FROM system.part_log WHERE $w AND database = '$BENCH_DB'
        ORDER BY event_time_microseconds FORMAT CSVWithNames" > "$d/part_log.csv" || true
}

# ---------------------------------------------------------------- khung chạy 1 stage
run_stage() {
  local st="$1"; shift
  local d="$LD/$st"
  if [ -f "$d/DONE" ] && [ -z "${FORCE:-}" ]; then log "[$L] $st: đã xong — bỏ qua (FORCE=1 để chạy lại)"; return 0; fi
  # stage dở dang từ lần trước: hủy truy vấn còn treo rồi làm lại từ đầu
  chq0 "KILL QUERY WHERE log_comment LIKE 'bench|$RUN|$L|$st|%' SYNC" >/dev/null 2>&1 || true
  rm -rf "$d"; mkdir -p "$d"
  require_free_ram
  log "[$L] $st: bắt đầu (log: benchmark/${d#"$BENCH_DIR"/}/stage.log)"
  sampler_start "$d"
  local t0 t1 rc=0; t0=$(date +%s%3N)
  # chạy stage trong subshell nền có set -e THẬT. Nếu gọi kiểu `"$@" || rc=$?` thì bash bỏ qua set -e bên trong
  # hàm (ngữ cảnh ||) -> lỗi của chf / docker exec bị nuốt, stage vẫn ghi DONE (gặp 29/11 ở mart 07, serve)
  ( set -e; "$@" ) > "$d/stage.log" 2>&1 &
  wait $! || rc=$?
  t1=$(date +%s%3N)
  sampler_stop "$d"
  printf 'run,level,stage,start_ms,end_ms,seconds,exit\n%s,%s,%s,%s,%s,%s,%s\n' "$RUN" "$L" "$st" "$t0" "$t1" \
    "$(awk "BEGIN{printf \"%.2f\", ($t1-$t0)/1000}")" "$rc" > "$d/timing.csv"
  export_ch_logs "$st" "$d" "$t0" "$t1"
  if [ "$rc" -ne 0 ]; then log "[$L] $st: LỖI (exit $rc) — 40 dòng cuối:"; tail -40 "$d/stage.log"; exit "$rc"; fi
  date '+%F %T' > "$d/DONE"
  log "[$L] $st: xong sau $(awk "BEGIN{printf \"%.1f\", ($t1-$t0)/1000}") s"
}

bronze_fingerprint() {   # hash nội dung bronze (bỏ ingested_at) để so Spark với SQL
  local t="$1" cols
  cols=$(chq "SELECT arrayStringConcat(groupArray(name), ', ') FROM (SELECT name FROM system.columns
              WHERE database = currentDatabase() AND table = '$t' AND name != 'ingested_at' ORDER BY position)")
  chq "SELECT '$t', count(), sum(cityHash64($cols)) FROM $t FORMAT TSV"
}
