# deploy/swarm — Kafka + ClickHouse HA + Dashboard + nginx trên Docker Swarm (12 máy)

Tài liệu chi tiết: [`docs/swarm/SWARM_DEPLOY.md`](../../docs/swarm/SWARM_DEPLOY.md) và [`docs/swarm/REPLICATED_DATABASE.md`](../../docs/swarm/REPLICATED_DATABASE.md).

> **Trạng thái:** toàn bộ file chỉ được viết, **chưa chạy thử**. IP worker Kafka và registry còn để trống. Chưa có LB riêng cho ClickHouse.

## 1. Cụm đích (4 nhóm × 3 máy)

| Nhóm (nhãn `tier`) | Máy | Tài nguyên máy | Chạy |
|---|---|---|---|
| `keeper` | 3 manager | 2 vCPU / 4 GB | `keeper-1..3` |
| `db` | 3 worker | 2 vCPU / 8 GB | `kafka-N` + `clickhouse-N` |
| `dash` | 3 worker | 1 vCPU / 2 GB | `dashboard-N` (đọc đúng replica `clickhouse-N`) |
| `lb` | 3 worker | 1 vCPU / 2 GB | `nginx-lb` (global, phân client tới 3 dashboard) |

Mỗi nhóm có nhãn `slot=1|2|3`; service `-N` ghim vào máy có `slot=N`. IP các máy chưa điền trong file nào (nhãn gán theo tên node).

```
client ──► nginx (3 máy lb, cổng 80, ip_hash) ──► dashboard-1 ──► clickhouse-1 ┐
                                              ├─► dashboard-2 ──► clickhouse-2 ├─ 1 shard × 3 replica
                                              └─► dashboard-3 ──► clickhouse-3 ┘      │
 Keeper-1..3 (3 manager) ◄── điều phối nhân bản ──────────────────────────────────────┘
 Kafka-1..3 (cùng máy db với ClickHouse): KRaft, RF 3, min ISR 2, 6 partition
```

| Container | CPU | RAM limit | RAM reserve | Cổng mở trên máy |
|---|---|---|---|---|
| clickhouse | 1 | 4G | 3G | 8123, 9000 (máy db) |
| kafka | 1 | 3G | 2G (heap 1536M) | 9092 (máy db) |
| keeper | 1 | 1G | 512M | không |
| dashboard | 1 | 1G | 512M | không (chỉ nginx vào, qua `dashboard-net`) |
| nginx | 0.5 | 256M | 64M | 80, 8088 (máy lb) |

Máy db: 2 vCPU và 7G/8G, rất sát. ClickHouse chỉ có 1 vCPU nên các truy vấn mart nặng sẽ chậm.

## 2. Đã tạo những gì

```
deploy/swarm/
├─ deploy-compose.yml    13 service: kafka×3 keeper×3 clickhouse×3 dashboard×3 nginx-lb(global)
│                        3 overlay (kafka-net, clickhouse-net, dashboard-net), 13 config, 2 secret
├─ env/
│  ├─ stack.env          biến nội suy: image, tài nguyên, DATA_ROOT, CONFIG_VERSION (DASHBOARD_IMAGE còn <REGISTRY>)
│  ├─ kafka.common.env, kafka-1..3.env (CÒN <IP_WORKER_N>), keeper.env, clickhouse.env, dashboard.env
├─ config/
│  ├─ keeper/keeper_1..3.xml
│  ├─ clickhouse/{config.d, macros, users.d}
│  └─ nginx/nginx.conf
├─ dashboard/Dockerfile  image dashboard cho Swarm (code + SQL đóng sẵn)
├─ secrets/              clickhouse_admin_username.txt / _password.txt (đã tạo, git bỏ qua) + 2 .template
├─ init/00_create_database.sql
└─ scripts/              00_prepare_hosts, 01_label_nodes, 02_init_kafka_topics, 03_init_clickhouse,
                         04_build_push_dashboard, deploy
```

Secret thật: user `clickhouse`, mật khẩu ngẫu nhiên 32 ký tự trong `secrets/clickhouse_admin_password.txt` (không commit). Dashboard và ClickHouse dùng chung 2 secret này.

## 3. Cách chạy cụm lên

Điều kiện: 12 máy đã trong cùng Swarm; mở giữa các node `2377/tcp`, `7946/tcp+udp`, `4789/udp`; Docker Compose v2 trên manager; một registry mà mọi node pull được.

1. **Kiểm tra cụm** (manager): `docker node ls` thấy 3 manager + 9 worker `Ready`.
2. **Gán nhãn** (manager), thứ tự tên node = slot 1, 2, 3 (slot của `dash` nên cùng thứ tự với `db`):
   ```bash
   bash scripts/01_label_nodes.sh keeper <m1> <m2> <m3>
   bash scripts/01_label_nodes.sh db     <w1> <w2> <w3>
   bash scripts/01_label_nodes.sh dash   <d1> <d2> <d3>
   bash scripts/01_label_nodes.sh lb     <l1> <l2> <l3>
   ```
3. **Chuẩn bị thư mục** (trên TỪNG máy, sudo): manager `ROLE=keeper`, máy db `ROLE=db`, máy dash/lb `ROLE=none` (chỉ kiểm tra múi giờ): `sudo ROLE=db bash scripts/00_prepare_hosts.sh`.
4. **Điền IP Kafka**: sửa `<IP_WORKER_N>` trong `env/kafka-N.env` thành IP máy db slot N.
5. **Registry + image dashboard**: điền `<REGISTRY>` trong `DASHBOARD_IMAGE` (`env/stack.env`), `docker login <registry>`, rồi trên máy có mã nguồn: `bash scripts/04_build_push_dashboard.sh`.
6. **Kiểm tra render**: `bash scripts/deploy.sh config`.
7. **Deploy**: `bash scripts/deploy.sh`; theo dõi `docker stack services ecom` đến khi đủ task `Running` (3 kafka + 3 keeper + 3 clickhouse + 3 dashboard + 3 nginx = 15).
8. **Tạo topic Kafka**: `bash scripts/02_init_kafka_topics.sh`.
9. **Khởi tạo ClickHouse**: `bash scripts/03_init_clickhouse.sh` (thêm `ddl` để tạo bảng raw→mart).
10. **Kiểm tra**: `curl http://<IP_máy_lb>/` ra trang dashboard; `curl http://<IP_máy_lb>:8088/nginx-health` ra `ok`; `SELECT * FROM system.replicas` thấy đủ 3 replica.

Sửa file trong `config/`: tăng `CONFIG_VERSION` trong `env/stack.env` rồi `deploy.sh` lại. Gỡ stack: `bash scripts/deploy.sh rm` (không xoá dữ liệu).

## 4. Hướng phát triển tiếp theo

- **Điểm vào duy nhất cho client:** hiện có 3 IP nginx. Dùng DNS 3 bản ghi A, hoặc LB của nhà cung cấp cloud trỏ vào 3 máy `lb` (health check `:8088/nginx-health`). `ip_hash` giữ mỗi client ở một dashboard, cả 3 nginx cùng cấu hình nên nhất quán.
- **Phát hiện ClickHouse hỏng:** nginx chỉ thấy dashboard chết (kết nối lỗi), không thấy replica của nó chết; khi đó người dùng dính vào dashboard đó báo lỗi. Cải tiến: healthcheck dashboard kiểm tra ClickHouse, hoặc health check chủ động.
- **LB riêng cho ClickHouse** (client ngoài/ETL vào một địa chỉ): nginx `http` 8123 (đọc, `least_conn`), 8124 (ghi, một replica chính + backup), `stream` 9000, và bỏ publish 8123/9000 trên máy db.
- **MTU overlay:** nếu các nhóm máy nằm ở nhà cung cấp khác nhau, đặt `driver_opts com.docker.network.driver.mtu: 1400` cho các overlay (phải xoá và tạo lại network).
- **Bảo mật** (để sau): TLS cho nginx, firewall chỉ mở 80 cho client và SSH cho máy bạn, Kafka xác thực, chặn 8123/9000/9092 từ internet.
- **Chia shard** (3 shard × 1 replica): đã phân tích, không khuyến nghị cho dữ liệu hiện tại; xem phần trao đổi trước, chưa có module thử nghiệm.
