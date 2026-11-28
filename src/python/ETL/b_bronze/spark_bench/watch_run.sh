#!/usr/bin/env bash
# Theo dõi 1 lần chạy đang diễn ra (dùng khi shell của measure_spark.sh bị dừng vì máy thiếu RAM):
# tiếp tục lấy mẫu vào results/<label>/samples.csv, giữ chốt bảo vệ RAM, in ra khi stage đổi / job xong.
#   bash watch_run.sh <label>
set -u
export MSYS_NO_PATHCONV=1
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
label=$1; OUT="$HERE/results/$label"; R=/tmp/spark_bench/runs/$label
MIN_FREE_MB=${MIN_FREE_MB:-700}
# dùng lại hàm sample() của measure_spark.sh
eval "$(sed -n '/^mb() {/,/^}/p; /^sample() {/,/^}/p' "$HERE/measure_spark.sh")"
VHDX=/e/DockerDesktopWSL/disk/docker_data.vhdx
WORKERS="spark_worker_1 spark_worker_2"
[ -s "$OUT/samples.csv" ] || echo "ts,epoch,win_free_mb,vhdx_mb,mem_clickhouse_mb,mem_master_mb,mem_worker1_mb,mem_worker2_mb,local_worker1_mb,local_worker2_mb" > "$OUT/samples.csv"
prev=""; low=0
while true; do
    sample >> "$OUT/samples.csv"
    t=$(docker exec spark_master cat "$R/timing.txt" 2>/dev/null)
    if grep -q exit_code <<< "$t"; then echo "DONE $label"; echo "$t"; exit 0; fi
    id=$(curl -s localhost:4040/api/v1/applications 2>/dev/null | python -c "import sys,json; print(json.load(sys.stdin)[0]['id'])" 2>/dev/null)
    if [ -n "$id" ]; then
        cur=$(curl -s "localhost:4040/api/v1/applications/$id/stages" | python -c "import sys,json; print(sorted([(s['stageId'],s['status'],s['numTasks']) for s in json.load(sys.stdin)]))" 2>/dev/null)
        [ -n "$cur" ] && [ "$cur" != "$prev" ] && { echo "$(date +%T) $label stages: $cur | $(tail -1 "$OUT/samples.csv")"; prev=$cur; }
    fi
    for w in $WORKERS; do
        [ "$(docker inspect -f '{{.State.OOMKilled}}' "$w" 2>/dev/null)" = true ] && echo "$w OOMKilled"
    done
    free=$(awk '/MemFree/ { printf "%d", $2 / 1024 }' /proc/meminfo)
    if [ "$free" -lt "$MIN_FREE_MB" ]; then low=$((low + 1)); else low=0; fi
    if [ "$low" -ge 2 ]; then
        echo "ABORT_LOW_RAM win_free_mb=$free $(date '+%F %T')" | tee -a "$OUT/abort.txt"
        docker exec spark_master pkill -f org.apache.spark.deploy.SparkSubmit
    fi
    sleep 30
done
