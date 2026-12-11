# deploy/swarm — Spark + Kafka + ClickHouse HA + haproxy + Dashboard + nginx trên Docker Swarm (15 máy AWS)

Tài liệu chi tiết: [`docs/swarm/SWARM_DEPLOY.md`](../../docs/swarm/SWARM_DEPLOY.md) và [`docs/swarm/REPLICATED_DATABASE.md`](../../docs/swarm/REPLICATED_DATABASE.md).

> **Trạng thái:** viết xong, `docker stack config` render được, **chưa deploy thử**. Registry còn để trống. **Chỉ nginx mở cổng ra ngoài** (80, 8088); mọi thứ khác chỉ trong mạng overlay.

## 1. Cụm đích (nhãn node `role`, 15 máy)

| Nhãn `role` | Máy | Chạy | CPU / RAM limit |
|---|---|---|---|
| `manager-1..3` | 3 | `spark-master` (1 bản, trên 1 trong 3 manager) | 1 / 2G |
| `spark-wk-1..3` | 3 | `spark-worker-N` | 2 / 3G (executor 2 core, 2g) |
| `storage-1..3` | 3 | `keeper-N` + `kafka-N` + `clickhouse-N` | keeper 1/2G, kafka 1/6G (heap 4G), clickhouse 2/6G |
| `haproxy-1..2` | 2 | `haproxy-N` | 2 / 512M |
| `dashboard-1..2` | 2 | `dashboard-N` | 2 / 512M |
| `nginx-1..2` | 2 | `nginx-N` (cổng 80, 8088 mở ra ngoài) | 2 / 512M |

```
client ─► nginx-1|2 (:80, ip_hash) ─► dashboard-1|2 ─► haproxy (alias haproxy-1|2, :8123) ─► clickhouse-2 | clickhouse-3
Spark (job trong spark-master) ─► spark-worker-1..3 ─► đọc kafka-1..3 (:9093), ghi clickhouse-1 (:8123)
Keeper-1..3 điều phối nhân bản ClickHouse; Kafka KRaft RF 3, min ISR 2
EFS (chỉ Spark): /mnt/efs/ecom/spark/{checkpoints,master_recovery}
```

**CPU/RAM của mọi service nằm ở `env/resources.env`** — đổi ở đó rồi `scripts/deploy.sh`.

Máy EC2 tối thiểu: storage 4 vCPU / 16 GiB (dùng 4 CPU và 14G); manager và spark-wk 2 vCPU / 4 GiB; haproxy/dashboard/nginx 2 vCPU và RAM >= 1-2 GiB (`t4g.nano` 0,5 GiB không đủ cho container 512M). Mọi máy là Graviton (arm64): image phải có bản `linux/arm64`.

## 2. Đã tạo những gì

```
deploy/swarm/
├─ deploy-compose.yml    19 service: kafka×3 keeper×3 clickhouse×3 haproxy×2 dashboard×2 nginx×2 spark-master×1 spark-worker×3
│                        4 overlay (kafka-net, clickhouse-net, dashboard-net, spark-net), 14 config, 2 secret
├─ env/                  resources.env (CPU/RAM), stack.env (image, DATA_ROOT, EFS_ROOT, subnet Spark), kafka*.env, keeper.env,
│                        clickhouse.env, dashboard.env, spark.env  (mỗi file có bản *.template)
├─ config/               keeper, clickhouse, haproxy/haproxy.cfg, nginx/nginx.conf
├─ dashboard/Dockerfile  spark/Dockerfile       (image arm64, build + push registry)
├─ secrets/              clickhouse_admin_username.txt / _password.txt (+ .template)
├─ init/00_create_database.sql
└─ scripts/              00_prepare_hosts, 01_label_nodes, 02_init_kafka_topics, 03_init_clickhouse,
                         04_build_push_dashboard, 05_mount_efs, 06_build_push_spark, 07_install_disk_cleanup, deploy
```

## 3. Cách chạy cụm lên

Điều kiện: 15 máy đã trong cùng Swarm và đã gán nhãn `role`; mở giữa các node `2377/tcp`, `7946/tcp+udp`, `4789/udp`; Docker CLI ≥ 25 trên manager (có `docker stack config`); một registry mà mọi node pull được; EFS cùng VPC (TCP 2049 mở cho 3 manager + 3 spark-wk).

1. **Kiểm tra nhãn** (manager): `bash scripts/01_label_nodes.sh` (báo thiếu/trùng nhãn `role`).
2. **Thư mục** (trên TỪNG máy, sudo): `ROLE=manager|spark|storage|none`, ví dụ `sudo ROLE=storage bash scripts/00_prepare_hosts.sh`.
2b. **Dọn đĩa** (từng máy, sudo): `sudo bash scripts/07_install_disk_cleanup.sh` (cron xoá thư mục Spark spill sót, image cũ, cảnh báo đầy đĩa; ngưỡng ở `env/resources.env`). Nên gắn volume EBS riêng cho `/data/ecom`.
3. **EFS** (3 manager + 3 spark-wk): `sudo EFS_ID=fs-xxxx bash scripts/05_mount_efs.sh`.
4. **Registry + image**: điền `<REGISTRY>` trong `DASHBOARD_IMAGE` và `SPARK_IMAGE` (`env/stack.env`), `docker login <registry>`, rồi `bash scripts/04_build_push_dashboard.sh` và `bash scripts/06_build_push_spark.sh` (build `linux/arm64`, cần buildx).
5. **Secret + CLUSTER_ID**: tạo `secrets/*.txt`; sửa `CLUSTER_ID` trong `env/kafka.common.env`; chỉnh `env/resources.env` nếu máy EC2 khác bảng trên.
6. **Kiểm tra render**: `bash scripts/deploy.sh config`.
7. **Deploy**: `bash scripts/deploy.sh`; theo dõi `docker stack services ecom` đến khi đủ 19 task `Running`.
8. **Tạo topic Kafka**: `bash scripts/02_init_kafka_topics.sh`.
9. **Khởi tạo ClickHouse**: `bash scripts/03_init_clickhouse.sh` (thêm `ddl` để tạo bảng raw→mart).
10. **Kiểm tra**: `curl http://<IP_nginx>:8088/nginx-health` ra `ok`; `curl http://<IP_nginx>/` ra trang dashboard; `docker run --rm --network clickhouse-net busybox wget -qO- http://haproxy:8123/ping` ra `Ok.`; `SELECT * FROM system.replicas` thấy đủ 3 replica.

Sửa file trong `config/`: tăng `CONFIG_VERSION` trong `env/stack.env` rồi `deploy.sh` lại. Gỡ stack: `bash scripts/deploy.sh rm` (không xoá dữ liệu).

Chạy job Spark: `docker exec -it <container spark-master> ...` trên manager đang chạy nó, `--master spark://spark-master:7077`, Kafka `kafka-1:9093,kafka-2:9093,kafka-3:9093`, ClickHouse `clickhouse-1:8123`. Kafka và ClickHouse **không mở ra ngoài**, nên crawler/job phải chạy trong Swarm (join `kafka-net`, `clickhouse-net`).

## 4. Điều cần biết / hướng phát triển

- **Địa chỉ ngoài cho client:** 2 nginx có 2 IP riêng; tên miền Cloudflare (hoặc LB khác) do bạn cấu hình sau, trỏ vào 2 IP đó. Giới hạn truy cập cổng 80 bằng security group (ví dụ chỉ dải IP Cloudflare).
- **haproxy:** 2 bản chạy sẵn, cùng alias `haproxy`; Swarm DNS chia cho cả hai (active-active, không phải active/standby thật). ⚠ chưa kiểm chứng alias dùng chung 2 service.
- **Spark master:** 1 bản, recovery `FILESYSTEM` trên EFS; chết thì Swarm dựng lại trên manager khác, job streaming phải submit lại (checkpoint trên EFS giữ offset).
- **Chưa kiểm chứng:** image arm64 (kafka, clickhouse, keeper, spark, nginx, haproxy), dashboard 512M có thể OOM, checkpoint trên EFS chậm hơn đĩa, subnet `spark-net` (`10.77.0.0/24`) không được trùng VPC. Danh sách đầy đủ: `docs/swarm/SWARM_DEPLOY.md` mục 9.
- **Bảo mật (để sau):** TLS cho nginx, Kafka xác thực, EFS mã hoá khi truyền (efs-utils + TLS).
