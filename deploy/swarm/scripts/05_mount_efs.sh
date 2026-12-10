#!/usr/bin/env bash
# =============================================================================
# 05_mount_efs.sh - CHẠY TRÊN 3 MANAGER VÀ 3 SPARK-WK (sudo). Mount AWS EFS và tạo thư mục Spark.
# EFS chỉ dùng cho Spark: checkpoint (master + worker cùng thấy) và recovery của spark-master
# (master có thể chạy trên bất kỳ manager nên cả 3 manager đều phải mount).
#
#   sudo EFS_ID=fs-0123456789abcdef0 ./05_mount_efs.sh
#   (REGION mặc định ap-southeast-2; điểm mount mặc định /mnt/efs; EFS_ROOT=/mnt/efs/ecom)
#
# Yêu cầu: security group của EFS cho phép TCP 2049 từ 6 máy trên. Dùng NFSv4.1 thuần (nfs-common),
# không cần amazon-efs-utils (không mã hoá khi truyền; muốn TLS thì cài efs-utils và dùng -t efs -o tls).
# =============================================================================
set -euo pipefail

EFS_ID="${EFS_ID:?Đặt EFS_ID=fs-xxxxxxxx}"
REGION="${REGION:-ap-southeast-2}"
MNT="${MNT:-/mnt/efs}"
EFS_ROOT="${EFS_ROOT:-/mnt/efs/ecom}"
SPARK_UID="${SPARK_UID:-185}"

command -v mount.nfs4 >/dev/null || { apt-get update -y && apt-get install -y nfs-common; }
mkdir -p "${MNT}"

entry="${EFS_ID}.efs.${REGION}.amazonaws.com:/ ${MNT} nfs4 nfsvers=4.1,rsize=1048576,wsize=1048576,hard,timeo=600,retrans=2,noresvport,_netdev 0 0"
grep -qF "${EFS_ID}.efs.${REGION}" /etc/fstab || echo "${entry}" >> /etc/fstab
mountpoint -q "${MNT}" || mount "${MNT}"

mkdir -p "${EFS_ROOT}/spark/checkpoints" "${EFS_ROOT}/spark/master_recovery"
chown -R "${SPARK_UID}:${SPARK_UID}" "${EFS_ROOT}/spark"
echo "OK. EFS đã mount:"; findmnt "${MNT}"; ls -ld "${EFS_ROOT}"/spark/*
