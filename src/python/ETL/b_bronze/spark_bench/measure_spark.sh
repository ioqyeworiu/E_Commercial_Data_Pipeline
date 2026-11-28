#!/usr/bin/env bash
# =====================================================================================
# Đo 1 lần chạy job bronze product (1 biến thể trong variants/) trên cụm Spark standalone đang bật.
# Dùng cho BRONZE_SPARK_RESOURCE_TEST.md. Mở rộng từ docs/disk_usage/measure_bronze.sh.
#
#   bash measure_spark.sh run <label> <variant A|B1|B2|C> <executor_mem>   # chạy + lấy mẫu + thu số liệu
#   bash measure_spark.sh collect <label>                                    # chỉ thu lại số liệu (nếu shell bị dừng giữa chừng)
#   bash measure_spark.sh kill                                               # dừng spark-submit đang chạy
#
# - spark-submit chạy TÁCH RỜI trong spark_master (docker exec -d). Wrapper trong container tự ghi
#   start/end/exit_code vào timing.txt, nên shell này bị dừng (máy thiếu RAM) cũng không mất kết quả.
# - Event log Spark (số task, spill, bộ nhớ từng stage/executor) ghi vào /tmp/spark_bench/events/<label>.
# - Mỗi 30 s lấy mẫu: RAM trống của Windows, vhdx, RAM từng container, thư mục local (spill) của worker.
# - Bảo vệ máy: RAM trống của Windows < MIN_FREE_MB (700) ở 2 mẫu liên tiếp -> dừng job, ghi ABORT_LOW_RAM.
# - Job ghi vào bronze_product_snapshot__sparkbench (bảng nháp), không đụng bronze thật.
# =====================================================================================
set -u
export MSYS_NO_PATHCONV=1
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../../../.." && pwd)"
CT=/tmp/spark_bench                       # thư mục làm việc trong spark_master
VHDX=/e/DockerDesktopWSL/disk/docker_data.vhdx
MIN_FREE_MB=${MIN_FREE_MB:-700}
INTERVAL=${INTERVAL:-30}
WORKERS="spark_worker_1 spark_worker_2"
win() { cygpath -m "$1"; }   # docker.exe (Windows) không hiểu đường dẫn /e/... của Git Bash khi MSYS_NO_PATHCONV=1

mb() {  # "1.23GiB" / "512MiB" / "800KiB" -> MiB (số nguyên)
    awk -v v="$1" 'BEGIN { n = v + 0; if (v ~ /GiB/) n *= 1024; else if (v ~ /KiB/) n /= 1024; else if (v ~ /B$/ && v !~ /iB/) n /= 1048576; printf "%d", n }'
}

sample() {
    local free vhdx stats m w l
    free=$(awk '/MemFree/ { printf "%d", $2 / 1024 }' /proc/meminfo)
    vhdx=$(( $(stat -c %s "$VHDX" 2>/dev/null || echo 0) / 1048576 ))
    stats=$(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' 2>/dev/null)
    local row="$(date '+%F %T'),$(date +%s),$free,$vhdx"
    for c in clickhouse_server spark_master $WORKERS; do
        m=$(awk -v c="$c" '$1 == c { print $2 }' <<< "$stats")
        row="$row,$( [ -n "$m" ] && mb "$m" || echo )"
    done
    for w in $WORKERS; do
        l=$(docker exec "$w" du -sm /opt/spark/local 2>/dev/null | cut -f1)
        row="$row,${l:-}"
    done
    echo "$row"
}

collect() {   # collect <label>: copy timing/log/event log từ container + stderr executor từ bind mount worker
    local label=$1 OUT="$HERE/results/$1"
    mkdir -p "$OUT"
    docker cp "spark_master:$CT/runs/$label/." "$(win "$OUT")/"
    rm -rf "$OUT/eventlog"; mkdir -p "$OUT/eventlog"
    docker cp "spark_master:$CT/events/$label/." "$(win "$OUT")/eventlog/"
    local app
    app=$(grep -ho 'app-[0-9]*-[0-9]*' "$OUT/spark_submit.log" 2>/dev/null | head -1)
    echo "app_id=${app:-?}" > "$OUT/app_id.txt"
    if [ -n "$app" ]; then
        for n in 1 2; do
            local d="$REPO/docker_mount/spark_standalone/spark_worker_$n/work/$app"
            [ -d "$d" ] || continue
            for e in "$d"/*/; do
                local id; id=$(basename "$e")
                cp "$e/stderr" "$OUT/worker${n}_exec${id}_stderr.log" 2>/dev/null
            done
        done
        # số lần spill theo log executor (UnsafeExternalSorter)
        { echo "file,spill_count,spill_mib_in_memory";
          for f in "$OUT"/worker*_stderr.log; do
              [ -f "$f" ] || continue
              grep -o 'spilling sort data of [0-9.]* [KMG]iB' "$f" | awk -v f="$(basename "$f")" '
                  { v = $5; if ($6 == "GiB") v *= 1024; if ($6 == "KiB") v /= 1024; s += v; n++ }
                  END { printf "%s,%d,%.0f\n", f, n, s }'
          done; } > "$OUT/executor_spill_log.csv"
    fi
    cat "$OUT/timing.txt" 2>/dev/null
}

case "${1:-}" in
kill)
    docker exec spark_master pkill -f org.apache.spark.deploy.SparkSubmit && echo "đã dừng spark-submit"
    exit 0 ;;
collect)
    collect "$2"; exit 0 ;;
run) ;;
*) sed -n '2,18p' "$0"; exit 1 ;;
esac

label=$2; variant=$3; exec_mem=$4
OUT="$HERE/results/$label"; mkdir -p "$OUT"
[ -d "$HERE/variants/$variant" ] || { echo "không có variants/$variant (chạy make_variants.py)"; exit 1; }
if docker exec spark_master pgrep -f org.apache.spark.deploy.SparkSubmit >/dev/null; then
    echo "đang có spark-submit chạy trong spark_master, dừng lại"; exit 1
fi

# file do docker cp tạo ra thuộc root -> xoá bằng root, tạo thư mục bằng user spark (user chạy job)
docker exec -u root spark_master rm -rf "$CT/$variant" "$CT/runs/$label" "$CT/events/$label"   && docker exec spark_master mkdir -p "$CT/runs/$label" "$CT/events/$label"   || { echo "chuẩn bị thư mục trong spark_master thất bại"; exit 1; }
docker cp "$(win "$HERE/variants/$variant")" "spark_master:$CT/$variant" >/dev/null || { echo "docker cp biến thể thất bại"; exit 1; }

{
    echo "label=$label variant=$variant executor_memory=$exec_mem"
    for w in $WORKERS; do
        docker inspect -f '{{.Name}} state={{.State.Status}} mem_limit={{.HostConfig.Memory}} cmd={{join .Config.Cmd " "}}' "$w" 2>/dev/null
    done
    docker exec clickhouse_server clickhouse-client --user=clickhouse --password=123456 -q \
        "SELECT 'raw_parts', count(), sum(rows) FROM system.parts WHERE active AND database='ecommercial_warehouse' AND table='raw_product_snapshot'"
} > "$OUT/env.txt"

SUBMIT="/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --driver-memory 500m --executor-memory $exec_mem --executor-cores 1 \
  --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://$CT/events/$label \
  --conf spark.eventLog.logStageExecutorMetrics=true --conf spark.executor.processTreeMetrics.enabled=true \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,com.clickhouse:clickhouse-jdbc:0.8.3 \
  --conf spark.jars.ivy=/tmp/.ivy \
  load_bronze_product_snapshot.py"
R=$CT/runs/$label
docker exec -d -w "$CT/$variant" spark_master bash -c "
  s=\$(date +%s); echo \"start=\$(date '+%F %T %Z') start_epoch=\$s\" > $R/timing.txt
  $SUBMIT > $R/spark_submit.log 2>&1; rc=\$?
  e=\$(date +%s); { echo \"end=\$(date '+%F %T %Z') end_epoch=\$e\"; echo exit_code=\$rc; echo duration_sec=\$((e - s)); } >> $R/timing.txt"   || { echo "docker exec -d thất bại"; exit 1; }
for _ in 1 2 3 4 5 6 7 8 9 10; do
    docker exec spark_master test -s "$R/timing.txt" && break
    sleep 2
done
docker exec spark_master test -s "$R/timing.txt" || { echo "wrapper không ghi được $R/timing.txt, job không chạy"; exit 1; }
echo "đã chạy $label ($variant, executor $exec_mem) lúc $(date '+%F %T')"

echo "ts,epoch,win_free_mb,vhdx_mb,mem_clickhouse_mb,mem_master_mb,mem_worker1_mb,mem_worker2_mb,local_worker1_mb,local_worker2_mb" > "$OUT/samples.csv"
low=0
while true; do
    sample >> "$OUT/samples.csv"
    docker exec spark_master grep -q exit_code "$R/timing.txt" 2>/dev/null && break
    free=$(awk '/MemFree/ { printf "%d", $2 / 1024 }' /proc/meminfo)
    if [ "$free" -lt "$MIN_FREE_MB" ]; then low=$((low + 1)); else low=0; fi
    if [ "$low" -ge 2 ]; then
        echo "ABORT_LOW_RAM win_free_mb=$free $(date '+%F %T')" | tee -a "$OUT/abort.txt"
        docker exec spark_master pkill -f org.apache.spark.deploy.SparkSubmit
    fi
    sleep "$INTERVAL"
done
sample >> "$OUT/samples.csv"
collect "$label"
