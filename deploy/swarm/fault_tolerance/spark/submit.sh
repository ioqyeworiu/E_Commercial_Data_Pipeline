#!/usr/bin/env bash
# =============================================================================
# submit.sh - chạy BÊN TRONG container spark-master (ft.sh setup chép file này lên EFS):
#   docker exec -d $(docker ps -q -f name=ecom_spark-master.) bash /opt/spark/checkpoints/_ft/submit.sh
# (hoặc ./ft.sh spark-submit trên manager đang giữ spark-master)
# Log: /opt/spark/checkpoints/_ft/logs/ft_stream_<giờ>.log (EFS, đọc từ mọi manager: ./ft.sh spark-log).
# Executor 500m: cần SPARK_WORKER_MEMORY >= 512m trong env/resources.env (README, bước P2).
# =============================================================================
set -uo pipefail
FT=/opt/spark/checkpoints/_ft
set -a
# shellcheck disable=SC1091
. "${FT}/ft.env"
set +a
mkdir -p "${FT}/logs"
exec >"${FT}/logs/ft_stream_$(date +%Y%m%d_%H%M%S).log" 2>&1

# Driver bind đúng IP trên spark-net (container có 3 mạng), giống cách spark-worker chọn IP.
DRIVER_HOST="${FT_DRIVER_HOST:-$(hostname -i | tr ' ' '\n' | grep "^${FT_SPARK_NET_PREFIX:-10.77.0.}" | head -1)}"
DRIVER_HOST="${DRIVER_HOST:-spark-master}"
echo "submit $(date '+%F %T') driver.host=${DRIVER_HOST}"

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --deploy-mode client \
  --driver-memory "${FT_DRIVER_MEM:-500m}" --executor-memory "${FT_EXECUTOR_MEM:-500m}" \
  --executor-cores 1 --total-executor-cores "${FT_TOTAL_CORES:-3}" \
  --conf spark.driver.host="${DRIVER_HOST}" --conf spark.driver.bindAddress=0.0.0.0 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0,com.clickhouse:clickhouse-jdbc:0.8.3 \
  --conf spark.jars.ivy=/tmp/.ivy \
  "${FT}/ft_stream.py"
echo "exit=$? $(date '+%F %T')"
