#!/usr/bin/env bash
# Chạy cả 5 mức (LEVELS trong bench.env), chạy tiếp được: stage nào có DONE thì bỏ qua.
#   bash benchmark/scripts/31_run_all.sh            # mọi mức, mọi stage mặc định
#   RUN=r1 bash benchmark/scripts/31_run_all.sh
# Nên chạy tách khỏi phiên terminal (chạy lâu ~6-7 giờ), ví dụ trong PowerShell:
#   Start-Process -WindowStyle Hidden "D:/apps/Git/bin/bash.exe" -ArgumentList '-lc "cd /e/UNIVERSITY_SUBJECTS/projects/E_Commercial_Data_Pipeline/benchmark && RUN=r1 bash scripts/31_run_all.sh > run_all.log 2>&1"'
#   (đường dẫn bash.exe theo máy: `where.exe bash` / Git for Windows). Đứt giữa chừng: chạy lại đúng lệnh đó.
# Một stage lỗi -> 30_run_level.sh thoát != 0 -> dừng cả lượt (set -e) để sửa rồi chạy lại.
source "$(dirname "$0")/lib.sh"
for L in $LEVELS; do
  stages="setup raw bronze_spark bronze_sql silver gold mart serve"
  [ "$L" = "10M" ] && stages="$stages dq"
  bash "$BENCH_DIR/scripts/30_run_level.sh" "$L" $stages
  # số đo + biểu đồ của mức (P7) — bỏ qua nếu chưa có script
  if [ -f "$BENCH_DIR/scripts/py/collect_metrics.py" ]; then
    bench_run python scripts/py/collect_metrics.py --level "$L" --run "${RUN:-r1}" || log "collect_metrics $L lỗi (chạy lại sau được)"
  fi
done
log "xong cả $LEVELS"
