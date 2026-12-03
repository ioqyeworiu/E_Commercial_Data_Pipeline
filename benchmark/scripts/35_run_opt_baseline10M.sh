#!/usr/bin/env bash
# Mốc cùng ngày ở mức lớn nhất: chạy lại cấu hình r1 (R0, chỉ sản phẩm) ở 10M sau khi 33_run_opt_all.sh xong 10M,
# để tách độ lệch giữa ngày đo r1 (29/11) và ngày đo o1 khỏi tác động của RA / RB (thêm ngoài kế hoạch, ~30 phút).
#   bash benchmark/scripts/35_run_opt_baseline10M.sh     (tự chờ level_10M/opt/DONE)
source "$(dirname "$0")/lib.sh"
cd "$BENCH_DIR"
while [ ! -f level_10M/opt/DONE ]; do sleep 30; done
KINDS=product bash scripts/32_run_opt.sh 10M raw_R0 || exit 1
python scripts/py/collect_opt.py --level 10M --bench-dir "$BENCH_DIR" || exit 1
log "o1 mốc cùng ngày 10M xong"
