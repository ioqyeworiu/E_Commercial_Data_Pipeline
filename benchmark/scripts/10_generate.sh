#!/usr/bin/env bash
# P5: sinh bộ dữ liệu đầy đủ + kiểm chứng, chạy tách rời (chạy lại được: bước đã xong có marker nên được bỏ qua)
#   bash benchmark/scripts/10_generate.sh            # SCALE / GEN_WORKERS / SEED lấy từ bench.env
#   theo dõi: tail -f benchmark/data/generate.log  ; xong khi có benchmark/data/generate.exit (0 = đạt)
source "$(dirname "$0")/lib.sh"
cd "$BENCH_DIR"
mkdir -p "$DATA_DIR"
if [ -f "$DATA_DIR/generate.exit" ] && [ "$(cat "$DATA_DIR/generate.exit")" = "0" ]; then
  log "đã sinh + kiểm chứng xong ($DATA_DIR/manifest.json, dataset/VALIDATION.md) — bỏ qua"; exit 0
fi
rm -f "$DATA_DIR/generate.exit"
require_free_ram
bench_detach generate "python dataset/generate.py --scale $SCALE --workers $GEN_WORKERS --seed $SEED --out $DATA_DIR \
  && python dataset/validate.py --data $DATA_DIR"
