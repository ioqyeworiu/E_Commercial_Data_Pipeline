#!/usr/bin/env bash
# =============================================================================
# ft.sh - bộ công cụ thử nghiệm khả năng chịu lỗi cho stack Swarm "ecom".
# Phiếu thử nghiệm (làm theo + điền kết quả): README.md cùng thư mục.
# Chạy trên 1 manager (riêng 'web' chạy trên laptop):  ./ft.sh <lệnh> [tham số]
# =============================================================================
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
for f in common setup status probes fault spark report; do
  # shellcheck disable=SC1090
  . "${HERE}/lib/${f}.sh"
done

usage() {
  cat <<'USAGE'
Cách dùng: ./ft.sh <lệnh> [tham số]

Chuẩn bị / dọn   setup | prepull | cleanup | collect
Trạng thái       status [swarm kafka keeper ch haproxy spark] | where [service|all]
Probe            probes start|stop|logs [read|write] [n] | watch
                 web <IP_nginx-1> [IP_nginx-2]          (chạy trên LAPTOP)
Ca thử           begin FT-xx | end | mark "<nhãn>"
Gây lỗi          down <svc...> | up <svc...> | kill <svc>   (svc: clickhouse-2, kafka-1, haproxy-1 ...)
Kafka            kafka-load [topic] [số bản ghi] [msg/s] | kafka-check [topic]
ClickHouse       sql <clickhouse-N> "<câu lệnh>" | ch-compare
Spark (nhóm G)   spark-submit | spark-stop | spark-log [n] | spark-gaps [host]
Báo cáo          outage <read|write|web|file> [FT-xx | <từ_epoch> <đến_epoch>]
USAGE
}

cmd="${1:-help}"
[ $# -gt 0 ] && shift
case "${cmd}" in help|-h|--help) usage; exit 0 ;; esac
ensure_run

case "${cmd}" in
  setup)        ft_setup ;;
  prepull)      ft_prepull ;;
  cleanup)      ft_cleanup ;;
  collect)      ft_collect ;;
  status)       ft_status "$@" ;;
  where)        ft_where "$@" ;;
  probes)       ft_probes "$@" ;;
  watch)        ft_watch ;;
  web)          ft_web "$@" ;;
  begin)        ft_begin "$@" ;;
  end)          ft_end ;;
  mark)         [ $# -gt 0 ] || die "Cách dùng: ./ft.sh mark \"<nhãn>\""; mark "$@" ;;
  down)         ft_down "$@" ;;
  up)           ft_up "$@" ;;
  kill)         ft_kill "$@" ;;
  sql)          ft_sql "$@" ;;
  kafka-load)   ft_kafka_load "$@" ;;
  kafka-check)  ft_kafka_check "$@" ;;
  ch-compare)   ft_ch_compare ;;
  spark-submit) ft_spark_submit ;;
  spark-stop)   ft_spark_stop ;;
  spark-log)    ft_spark_log "$@" ;;
  spark-gaps)   ft_spark_gaps "$@" ;;
  outage)       ft_outage "$@" ;;
  *)            usage; die "Lệnh không rõ: ${cmd}" ;;
esac
