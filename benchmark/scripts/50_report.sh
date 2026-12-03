#!/usr/bin/env bash
# Gom số đo + vẽ biểu đồ + sinh README cho mọi mức đã chạy, rồi phần so sánh trong README tổng.
#   bash benchmark/scripts/50_report.sh            # các mức trong LEVELS (bench.env) có level_<L>/*/DONE
#   RUN=t0 bash benchmark/scripts/50_report.sh 100k # chỉ một vài mức
# Chạy lại bao nhiêu lần cũng được: README giữ nguyên phần nhận xét viết tay.
source "$(dirname "$0")/lib.sh"
cd "$BENCH_DIR"
LV="${*:-$LEVELS}"
done_lv=()
for L in $LV; do
  ls "level_$L"/*/DONE >/dev/null 2>&1 || { log "$L: chưa có stage nào xong — bỏ qua"; continue; }
  bench_run sh -c "cd /repo/benchmark && python scripts/py/collect_metrics.py --level $L --run ${RUN:-r1} >/dev/null \
    && cd scripts/py && python make_charts.py --level $L --bench-dir ../.. && python render_report.py --level $L --bench-dir ../.."
  done_lv+=("$L")
done
if [ "${#done_lv[@]}" -ge 2 ]; then
  bench_run sh -c "cd /repo/benchmark/scripts/py && python make_charts.py --compare ${done_lv[*]} --bench-dir ../.. \
    && python render_report.py --index ${done_lv[*]} --bench-dir ../.."
fi
log "báo cáo xong: ${done_lv[*]:-không có mức nào}"
