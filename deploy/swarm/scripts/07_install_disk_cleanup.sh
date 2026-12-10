#!/usr/bin/env bash
# =============================================================================
# 07_install_disk_cleanup.sh - CHẠY TRÊN TỪNG MÁY (sudo). Cài cron hằng ngày để giữ đĩa gọn:
#   1. (manager + spark-wk) xoá thư mục shuffle/spill Spark sót lại trong ${DATA_ROOT}/spark/*/local
#      mà KHÔNG có file nào sửa trong SPARK_LOCAL_TTL_DAYS ngày (executor bị kill/OOM/worker restart để lại;
#      spark.worker.cleanup chỉ dọn work/app-*, không dọn thư mục này). Job còn chạy ghi/đọc file liên tục nên không bị đụng.
#   2. (mọi máy) docker image prune: xoá image không task nào dùng và cũ hơn IMAGE_PRUNE_AGE_HOURS.
#   3. (mọi máy) cảnh báo vào syslog khi đĩa chứa DATA_ROOT dùng quá DISK_WARN_PERCENT.
# Ngưỡng nằm ở env/resources.env, ghi cứng vào script lúc cài: đổi ngưỡng thì chạy lại script này.
#
#   sudo ./07_install_disk_cleanup.sh              # cài cron (/etc/cron.d/ecom-disk) + /usr/local/sbin/ecom-disk-clean
#   DRY_RUN=1 ./07_install_disk_cleanup.sh         # chỉ in những gì sẽ xoá bây giờ, không cài, không xoá
#   sudo ./07_install_disk_cleanup.sh uninstall    # gỡ
# EBS không tự co: dọn để dùng lại chỗ, không làm volume nhỏ đi. Cần `cron` (apt-get install -y cron).
# =============================================================================
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; . "${HERE}/env/stack.env"; . "${HERE}/env/resources.env"; set +a

BIN=/usr/local/sbin/ecom-disk-clean
CRON=/etc/cron.d/ecom-disk

if [ "${1:-}" = "uninstall" ]; then rm -f "${BIN}" "${CRON}"; echo "Đã gỡ."; exit 0; fi

# nội dung chạy hằng ngày (giá trị ngưỡng được ghi cứng vào lúc cài)
clean_body() {
cat <<BODY
#!/usr/bin/env bash
# Sinh bởi 07_install_disk_cleanup.sh - đừng sửa tay, chạy lại script cài.
set -uo pipefail
DATA_ROOT="${DATA_ROOT}"
TTL_DAYS=${SPARK_LOCAL_TTL_DAYS}
WARN=${DISK_WARN_PERCENT}
IMG_H=${IMAGE_PRUNE_AGE_HOURS}
DRY="\${DRY_RUN:-}"

for base in "\${DATA_ROOT}"/spark/*/local; do
  [ -d "\${base}" ] || continue
  for d in "\${base}"/*/; do
    [ -d "\${d}" ] || continue
    # còn file nào sửa trong TTL ngày thì coi là đang dùng, bỏ qua
    if [ -z "\$(find "\${d}" -type f -mtime -"\${TTL_DAYS}" -print -quit 2>/dev/null)" ]; then
      if [ -n "\${DRY}" ]; then echo "SẼ XOÁ \${d}"; else rm -rf -- "\${d}"; logger -t ecom-disk "đã xoá thư mục Spark sót: \${d}"; fi
    fi
  done
done

if [ -n "\${DRY}" ]; then
  echo "SẼ CHẠY docker image prune -af --filter until=\${IMG_H}h"
else
  docker image prune -af --filter "until=\${IMG_H}h" >/dev/null 2>&1 || true
fi

if [ -d "\${DATA_ROOT}" ]; then
  use="\$(df --output=pcent "\${DATA_ROOT}" | tail -1 | tr -dc '0-9')"
  if [ "\${use:-0}" -ge "\${WARN}" ]; then
    msg="đĩa chứa \${DATA_ROOT} dùng \${use}% (ngưỡng \${WARN}%)"
    if [ -n "\${DRY}" ]; then echo "CẢNH BÁO \${msg}"; else logger -p user.warning -t ecom-disk "\${msg}"; fi
  fi
fi
BODY
}

if [ -n "${DRY_RUN:-}" ]; then
  tmp="$(mktemp)"; clean_body > "${tmp}"; DRY_RUN=1 bash "${tmp}"; rm -f "${tmp}"; exit 0
fi

[ "$(id -u)" = 0 ] || { echo "Cần sudo"; exit 1; }
command -v cron >/dev/null || command -v crond >/dev/null || echo "WARN: chưa có cron (sudo apt-get install -y cron)"
clean_body > "${BIN}"; chmod 755 "${BIN}"
echo "17 3 * * * root ${BIN} >/dev/null 2>&1" > "${CRON}"; chmod 644 "${CRON}"
echo "OK: ${CRON} -> ${BIN} (hằng ngày 03:17). Xem log: journalctl -t ecom-disk"
