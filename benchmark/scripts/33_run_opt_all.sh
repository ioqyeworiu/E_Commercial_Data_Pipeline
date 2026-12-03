#!/usr/bin/env bash
# Lượt thử tối ưu loader Spark (o1) cho mọi mức, chạy tiếp được (stage có DONE thì bỏ qua):
#   bash benchmark/scripts/33_run_opt_all.sh              # 1M 3M 5M 7M 10M
#   bash benchmark/scripts/33_run_opt_all.sh 3M 5M        # vài mức
# Mức 1M: thêm phần tách tác động từng cách (chỉ sản phẩm). Mọi mức: RB -> RA -> B12 (sản phẩm + review).
# Chạy lâu (~3 giờ) -> tách khỏi phiên terminal, ví dụ trong PowerShell:
#   Start-Process -WindowStyle Hidden "D:/apps/Git/bin/bash.exe" -ArgumentList '-lc "cd /e/UNIVERSITY_SUBJECTS/projects/E_Commercial_Data_Pipeline/benchmark && bash scripts/33_run_opt_all.sh > run_opt.log 2>&1"'
# Một stage lỗi (kể cả kiểm tra đúng đắn) -> dừng cả lượt để sửa rồi chạy lại đúng lệnh đó.
source "$(dirname "$0")/lib.sh"
S="$BENCH_DIR/scripts"
LV="${*:-$LEVELS}"
for L in $LV; do
  if [ "$L" = 1M ]; then
    # R0 / B0 = chạy lại r1 trong cùng ngày: kiểm tra cờ mặc định ra đúng hành vi cũ + độ lệch giữa 2 ngày đo
    KINDS=product bash "$S/32_run_opt.sh" 1M setup raw_R0 bronze_B0 raw_R3 raw_R4 raw_R5 raw_R5p raw_R0b
    bash "$S/32_run_opt.sh" 1M raw_RB raw_RA bronze_B12
    KINDS=product bash "$S/32_run_opt.sh" 1M bronze_B1 bronze_B2       # raw lúc này là của RA (đã loại trùng)
  else
    bash "$S/32_run_opt.sh" "$L" setup raw_RB raw_RA bronze_B12
  fi
  python "$S/py/collect_opt.py" --level "$L" --bench-dir "$BENCH_DIR" || log "collect_opt $L lỗi (chạy lại sau được)"
  date '+%F %T' > "$BENCH_DIR/level_$L/opt/DONE"
done
log "o1 xong các mức: $LV — tiếp: bash scripts/34_report_opt.sh"
