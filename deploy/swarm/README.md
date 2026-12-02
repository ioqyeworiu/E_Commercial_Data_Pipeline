# deploy/swarm — Kafka + ClickHouse HA trên Docker Swarm

Tài liệu chi tiết từng thành phần: [`docs/swarm/SWARM_DEPLOY.md`](../../docs/swarm/SWARM_DEPLOY.md) và [`docs/swarm/REPLICATED_DATABASE.md`](../../docs/swarm/REPLICATED_DATABASE.md).

> **Trạng thái:** toàn bộ file chỉ được viết, **chưa chạy thử**. Chưa có nginx load balancer. IP worker trong `env/kafka-N.env` còn để trống.

## 1. Cụm đích

| Vai trò | IP | Tài nguyên |
|---|---|---|
| manager | 52.65.153.242, 16.179.241.202, 3.106.82.20 | 2 vCPU / 4 GB |
| worker (slot 1, 2, 3) | 35.206.65.184, 35.209.206.236, 35.208.203.109 | 4 vCPU / 8 GB |

Dữ liệu chỉ chạy trên worker. Mỗi worker có đúng 1 `kafka-N` + 1 `keeper-N` + 1 `clickhouse-N` (ghim bằng nhãn node `slot=N`), nên mất 1 worker vẫn còn quorum 2/3.

| Container (mỗi worker) | CPU | RAM limit | Port mở trên worker |
|---|---|---|---|
| clickhouse-N | 2 | 3G | 8123 (HTTP), 9000 (native) |
| kafka-N | 1 | 2G | 9092 (client ngoài) |
| keeper-N | 1 | 2G | không mở |
| Tổng | 4 vCPU | 7G (chừa 1G cho OS) | |

Kafka: KRaft 3 node, RF 3, min ISR 2, 6 partition mặc định, giữ dữ liệu 70 ngày. ClickHouse: 1 shard × 3 replica, database `ENGINE=Replicated`. Múi giờ mọi container: Asia/Ho_Chi_Minh.

## 2. Đã tạo những gì

```
deploy/swarm/
├─ deploy-compose.yml    stack 9 service, 2 overlay (kafka-net, clickhouse-net), 12 config, 2 secret
├─ env/
│  ├─ stack.env          biến nội suy: tên stack, image, DATA_ROOT, tài nguyên, log, CONFIG_VERSION
│  ├─ kafka.common.env   cấu hình chung 3 broker
│  ├─ kafka-1..3.env     NODE_ID + advertised listener (CÒN <IP_WORKER_N> cần điền)
│  ├─ keeper.env, clickhouse.env
├─ config/
│  ├─ keeper/keeper_1..3.xml
│  └─ clickhouse/{config.d, macros, users.d}   cluster, keeper, mạng, log, macro từng replica, user
├─ secrets/              clickhouse_admin_username.txt / _password.txt (đã tạo, git bỏ qua) + 2 .template
├─ init/00_create_database.sql
└─ scripts/              00_prepare_hosts, 01_label_nodes, deploy, 02_init_kafka_topics, 03_init_clickhouse
```

Secret thật đã được tạo: user `clickhouse`, mật khẩu ngẫu nhiên 32 ký tự. Xem/đổi mật khẩu trong `secrets/clickhouse_admin_password.txt` (file không commit). Mật khẩu này khác mật khẩu ClickHouse dev hiện tại, nên Spark/dashboard phải đổi theo khi trỏ sang cụm.

## 3. Cách chạy cụm lên

Điều kiện: 6 máy đã trong cùng Swarm, mở giữa các node `2377/tcp`, `7946/tcp+udp`, `4789/udp`; Docker Compose v2 trên manager; copy thư mục `deploy/swarm/` lên 1 manager (và lên mỗi worker nếu muốn chạy `00_prepare_hosts.sh` ở đó).

1. **Kiểm tra cụm** (manager): `docker node ls` thấy 3 manager + 3 worker `Ready`.
2. **Chuẩn bị thư mục** (chạy trên TỪNG worker): `sudo bash scripts/00_prepare_hosts.sh` tạo `/data/ecom/...`, chown đúng uid, kiểm tra múi giờ.
3. **Gán nhãn** (manager): `bash scripts/01_label_nodes.sh <hostname-worker-1> <hostname-worker-2> <hostname-worker-3>`. Thứ tự này quyết định slot 1, 2, 3. Kiểm tra: `docker node inspect <node> --format '{{.Spec.Labels}}'`.
4. **Điền IP Kafka**: sửa `<IP_WORKER_N>` trong `env/kafka-N.env` thành IP worker slot N (slot 1 = 35.206.65.184, 2 = 35.209.206.236, 3 = 35.208.203.109 nếu gán theo thứ tự bảng trên).
5. **Kiểm tra render**: `bash scripts/deploy.sh config` (không deploy, chỉ in compose đã nội suy).
6. **Deploy**: `bash scripts/deploy.sh`. Theo dõi `docker stack services ecom` và `docker stack ps ecom --no-trunc` đến khi 9 task `Running`.
7. **Tạo topic Kafka**: `bash scripts/02_init_kafka_topics.sh` (`product_data_changes`, `user_review`; 6 partition, RF 3).
8. **Khởi tạo ClickHouse**: `bash scripts/03_init_clickhouse.sh` tạo database Replicated và kiểm tra 3 replica; thêm tham số `ddl` để chạy luôn DDL raw→mart.
9. **Kiểm tra nhanh**: `curl http://<IP_worker>:8123/ping` trả `Ok.`; `SELECT * FROM system.replicas` thấy đủ 3 replica; `kafka-topics.sh --describe` thấy ISR đủ 3.

Sửa file trong `config/`: tăng `CONFIG_VERSION` trong `env/stack.env` (v1 → v2) rồi `deploy.sh` lại, vì Swarm config là bất biến. Gỡ stack: `bash scripts/deploy.sh rm` (không xoá dữ liệu bind mount).

Điểm chưa kiểm chứng (tag image, `/entrypoint.sh` wrapper đọc secret, tự chuyển MergeTree sang Replicated, `joinGet` ở `load_silver_name_alias.sql`) xem mục "chưa kiểm chứng" trong `SWARM_DEPLOY.md`.

## 4. Hướng phát triển tiếp theo: nginx load balancer

Mục tiêu: client ngoài vào ClickHouse qua **một địa chỉ duy nhất**, thay vì từng IP worker.

```
client → 1 địa chỉ (AWS NLB hoặc DNS 3 bản ghi A) → nginx trên 3 manager → clickhouse-1..3
Kafka KHÔNG qua LB: client dùng bootstrap = 3 IP worker :9092
```

Việc cần làm:
1. Thêm `config/nginx/nginx.conf`: khối `http` cổng **8123** (đọc, `least_conn` 3 replica), cổng **8124** (ghi/ETL, clickhouse-1 chính, -2/-3 `backup`, tránh đọc replica chưa kịp đồng bộ), khối `stream` cổng **9000** (native), `/nginx-health` cổng **8088**. Dùng `resolver 127.0.0.11` để theo IP service; tắt buffering, `client_max_body_size 0`, timeout dài; không tự retry POST.
2. Thêm service `nginx-lb` vào compose: `mode: global`, `node.role == manager`, port `mode: host`, nối `clickhouse-net`, healthcheck. Thêm `NGINX_IMAGE` và tài nguyên (khoảng 1 CPU / 512M) vào `stack.env`.
3. Bỏ publish 8123/9000 của ClickHouse trên worker để chỉ vào qua LB.
4. Overlay `driver_opts` MTU 1400 nếu manager và worker khác cloud (MTU 1500 dễ làm gói lớn bị treo); phải xoá và tạo lại network đã có.
5. Tạo điểm vào duy nhất: AWS NLB TCP trước 3 manager (health check HTTP 8088), hoặc DNS round-robin nếu không dùng NLB.
6. Sau đó mới tới bảo mật: TLS cho LB, firewall (chỉ cho IP máy bạn SSH, chỉ mở 8123/9000/9092 cần thiết), Kafka xác thực.

Bản kế hoạch chi tiết đã soạn nằm trong lịch sử làm việc; khi sẵn sàng, yêu cầu triển khai nginx theo hướng trên.
