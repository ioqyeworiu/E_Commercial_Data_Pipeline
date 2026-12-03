#!/usr/bin/env bash
# Chạy extract_seed.py TÁCH RỜI trong container apache/kafka (có kafka-dump-log.sh; thêm python3 bằng apk).
# z_kafka-data/ được mount CHỈ ĐỌC. Kết quả: benchmark/dataset/seed/*.json, log ở seed/extract.log, mã thoát ở seed/exit_code.
#   bash benchmark/dataset/run_extract_seed.sh          # khoảng 10–20 phút
#   docker logs -f bench_seed_extract                     # theo dõi
set -euo pipefail
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
SEED_SRC="$ROOT/z_kafka-data"
WORK="$ROOT/benchmark/dataset"
NAME=bench_seed_extract
IMAGE=apache/kafka:4.4.0-rc4

[ -d "$SEED_SRC" ] || { echo "không thấy $SEED_SRC"; exit 1; }
mkdir -p "$WORK/seed"
rm -f "$WORK/seed/exit_code"
# product trước, review sau (review cần bảng url_id -> danh mục của product)
files=$( (cd "$SEED_SRC" && ls product_data_changes-*/*.log user_review-*/*.log) | sed 's#^#/data/#' | paste -sd, -)
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" --user root -m 1500m --cpus 2 -e KAFKA_HEAP_OPTS="-Xmx600m" \
  -v "$SEED_SRC:/data:ro" -v "$WORK:/work" --entrypoint sh "$IMAGE" -c "
    apk add --no-cache python3 >/dev/null 2>&1 || { echo 'apk add python3 lỗi' > /work/seed/extract.log; echo 2 > /work/seed/exit_code; exit 2; }
    start=\$(date +%s)
    /opt/kafka/bin/kafka-dump-log.sh --files '$files' --print-data-log 2>/dev/null \
      | python3 -X utf8 /work/extract_seed.py /work/seed > /work/seed/extract.log 2>&1
    rc=\$?
    echo \"elapsed_s=\$(( \$(date +%s) - start ))\" >> /work/seed/extract.log
    echo \$rc > /work/seed/exit_code" >/dev/null
echo "đã chạy tách rời: container $NAME ; xong khi có file benchmark/dataset/seed/exit_code"
