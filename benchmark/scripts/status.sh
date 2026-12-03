#!/usr/bin/env bash
# Tình trạng benchmark khi mở phiên mới: phase nào xong, job nào đang chạy, đĩa / RAM còn bao nhiêu.
source "$(dirname "$0")/lib.sh"
set +e
cd "$BENCH_DIR"
echo "== Phase (PROGRESS.md)"
grep -E '^\| P[0-9]' PROGRESS.md | cut -c1-140
echo
echo "== Dữ liệu ($DATA_DIR/)"
for f in tmp/catalog.pkl tmp/calib.json manifest.json validation.json kafka_levels.json; do
  if [ -e "$DATA_DIR/$f" ]; then echo "  ✅ $f"; else echo "  ⬜ $f"; fi
done
ls "$DATA_DIR"/tmp/A_w*.done 2>/dev/null | sed 's/^/  ✅ /'
for x in "$DATA_DIR"/*.exit; do [ -e "$x" ] && echo "  exit $(basename "$x" .exit) = $(cat "$x")"; done
echo
echo "== Mức"
for L in $LEVELS; do
  d="level_$L"; [ -d "$d" ] || { echo "  $d: chưa chạy"; continue; }
  echo "  $d: $(ls "$d"/*/DONE 2>/dev/null | xargs -r -n1 dirname | xargs -r -n1 basename | tr '\n' ' ')"
done
echo
echo "== Container benchmark đang chạy"
docker ps --format '  {{.Names}}\t{{.Status}}' | grep -E 'bench|load_kafka|spark_master|clickhouse_server|kafka_1'
echo
echo "== Tài nguyên"
echo "  RAM trống Windows: $(free_mb) MB (MIN_FREE_MB=$MIN_FREE_MB)"
df -h "$BENCH_DIR" | tail -1 | awk '{print "  Đĩa: còn "$4" / "$2}'
