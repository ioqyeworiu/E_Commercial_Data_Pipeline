# Triển khai Kafka + ClickHouse HA trên Docker Swarm

Thư mục cấu hình: `deploy/swarm/`. File stack: `deploy/swarm/deploy-compose.yml`.
Cơ chế nhân bản ClickHouse: [`REPLICATED_DATABASE.md`](REPLICATED_DATABASE.md).

> **Trạng thái**: toàn bộ file được viết nhưng **chưa chạy thử** (user tự triển khai). Các điểm chưa kiểm chứng đánh dấu ⚠ và tổng hợp ở mục 9.
> Phạm vi: **Kafka ×3 + ClickHouse Keeper ×3 + ClickHouse ×3 + Dashboard Streamlit ×3 + nginx ×3** trên 12 máy. Postgres, Spark, crawler triển khai sau (mục 8 nêu các chỗ phải đổi khi nối vào). Chưa có LB riêng cho ClickHouse.

## 1. Topology (12 máy, 4 nhóm)

```
 tier=keeper  3 manager (2 vCPU/4 GB)  slot 1..3 : keeper-N                      /data/ecom/keeper
 tier=db      3 worker  (2 vCPU/8 GB)  slot 1..3 : kafka-N + clickhouse-N        /data/ecom/{kafka,clickhouse}
 tier=dash    3 worker  (1 vCPU/2 GB)  slot 1..3 : dashboard-N  -> đọc clickhouse-N
 tier=lb      3 worker  (1 vCPU/2 GB)             : nginx-lb (mode global, 1 bản mỗi máy)

 client -> nginx (cổng 80, ip_hash) -> dashboard-1|2|3 -> clickhouse-1|2|3

 overlay kafka-net      : kafka-1..3                       (+ Spark, crawler sau này)
 overlay clickhouse-net : keeper-1..3, clickhouse-1..3, dashboard-1..3   (+ Spark sau này)
 overlay dashboard-net  : nginx-lb, dashboard-1..3         (nginx không nhìn thấy ClickHouse)
```

HA: mỗi thành phần có quorum 2/3 nên chịu được mất 1 máy của nhóm đó.
- Kafka: RF=3, `min.insync.replicas=2`, controller KRaft 3 voter.
- Keeper: raft 3 node, đặt trên 3 manager (cùng máy với tiến trình Swarm manager, nên RAM giới hạn 1G).
- ClickHouse: 1 shard × 3 replica (Replicated database).
- Dashboard: mỗi dashboard-N đọc đúng replica `clickhouse-N`; nginx phân client bằng `ip_hash` (Streamlit giữ session + WebSocket nên 1 client phải luôn vào cùng 1 dashboard).

Mỗi service ghim vào node bằng nhãn `tier` + `slot` (`placement.constraints`). Với Kafka/ClickHouse/Keeper đây là vì dữ liệu nằm ở bind mount trên đúng máy: Swarm không được chuyển task sang máy khác. Giới hạn: nginx chỉ phát hiện dashboard chết, không phát hiện replica ClickHouse của nó chết.

## 2. Cây thư mục và vai trò từng file

```
deploy/swarm/
├─ deploy-compose.yml                       stack Swarm (13 service = 15 task, 3 overlay network, 13 config, 2 secret)
├─ .gitignore                               không commit secrets/*.txt
├─ env/
│  ├─ stack.env                             biến nội suy ${VAR} trong yml (image, tài nguyên, DATA_ROOT, CONFIG_VERSION, log)
│  ├─ kafka.common.env                      biến môi trường chung 3 broker
│  ├─ kafka-1.env kafka-2.env kafka-3.env   biến riêng từng broker (NODE_ID, advertised listeners)
│  ├─ keeper.env                            biến cho 3 keeper (TZ)
│  ├─ dashboard.env                         biến cho 3 dashboard (TZ, DB, đường dẫn secret, SQL dir)
│  └─ clickhouse.env                        biến cho 3 clickhouse (TZ, access management)
├─ secrets/
│  ├─ clickhouse_admin_username.txt.template
│  └─ clickhouse_admin_password.txt.template   → copy thành *.txt (không có .template), điền giá trị
├─ dashboard/Dockerfile                     image dashboard cho Swarm (code + SQL đóng sẵn)
├─ config/
│  ├─ nginx/nginx.conf                      upstream dashboard-1..3, ip_hash, WebSocket
│  ├─ keeper/keeper_1.xml keeper_2.xml keeper_3.xml
│  └─ clickhouse/
│     ├─ config.d/10-cluster.xml 11-keeper.xml 12-network.xml 13-logging.xml
│     ├─ macros/ch1.xml ch2.xml ch3.xml
│     └─ users.d/00-default-restrict.xml 10-profile.xml
├─ init/00_create_database.sql              CREATE DATABASE ... ENGINE=Replicated
└─ scripts/
   ├─ 00_prepare_hosts.sh                   tạo thư mục bind mount + chown theo ROLE=keeper|db|none (chạy trên từng máy)
   ├─ 01_label_nodes.sh                     gán nhãn tier + slot cho từng nhóm 3 máy (chạy trên manager, 4 lần)
   ├─ 04_build_push_dashboard.sh            build + push image dashboard (chạy trên máy có mã nguồn)
   ├─ deploy.sh                             nạp env, render, `docker stack deploy`
   ├─ 02_init_kafka_topics.sh               tạo topic product_data_changes, user_review
   └─ 03_init_clickhouse.sh                 tạo Replicated DB, tuỳ chọn chạy DDL, kiểm tra replica
docs/swarm/SWARM_DEPLOY.md  REPLICATED_DATABASE.md
```

Không file cũ nào bị sửa (`docker-compose.yml`, `docker-compose-full.yml`, `CLAUDE.md`, `docker_mount*`, DDL/loader giữ nguyên).

## 3. Chi tiết `deploy-compose.yml`

### 3.1 Khác biệt so với compose thường (lý do viết lại thay vì dùng `docker-compose-full.yml`)

| Compose thường | Trong stack Swarm | Lý do |
|---|---|---|
| `container_name` | bỏ | Swarm tự đặt tên task; không hỗ trợ |
| `cpus`, `mem_limit` | `deploy.resources.limits/reservations` | Swarm chỉ nhận cách này |
| `depends_on` | bỏ, dùng `healthcheck` + `restart_policy: any` | Swarm bỏ qua `depends_on`; task tự khởi động lại tới khi keeper/kafka sẵn sàng |
| `build:` | không có | `docker stack deploy` bỏ qua `build`; image phải có trong registry |
| `ports: "127.0.0.1:9092:9092"` | `mode: host` | Mỗi node chỉ có 1 task nên publish host mode, không qua routing mesh |
| bridge network | overlay `attachable` | Giao tiếp giữa 12 máy (3 manager + 9 worker) |
| Mount file cấu hình bằng bind từ repo | Swarm `configs` | Swarm phân phối file đến node chạy task, không cần copy tay |
| Mật khẩu viết trong `environment`/file lẻ | Swarm `secrets` | Chỉ nằm trong `/run/secrets` của container cần dùng |
| 1 keeper | 3 keeper | 1 keeper là SPOF, mất là ClickHouse chỉ đọc |

### 3.2 Khối dùng chung (YAML anchor, đầu file)

- `x-logging`: `json-file`, `max-size=${LOG_MAX_SIZE}` (50m), `max-file=${LOG_MAX_FILE}` (5). Mỗi container tối đa ~250 MB log Docker, xoay vòng.
- `x-kafka`, `x-keeper`, `x-clickhouse`: phần giống nhau của 3 instance (image, env_file, healthcheck, network, logging).
- `x-*-resources`: giới hạn CPU/RAM lấy từ `env/stack.env`.
- `x-restart`: `condition: any`, delay 10s → task chết tự chạy lại.
- `x-update`: `parallelism: 1`, `order: stop-first`, `failure_action: rollback` → cập nhật từng service một; `stop-first` vì bind mount không cho 2 task cùng dùng một thư mục dữ liệu.

### 3.3 Service Kafka (`kafka-1..3`)

| Mục | Giá trị | Ghi chú |
|---|---|---|
| Image | `${KAFKA_IMAGE}` = `apache/kafka:4.4.0-rc4` | giữ như compose cũ |
| Placement | worker `tier=db`, `slot == N` | |
| Hostname | `kafka-N` | cần cố định vì `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9094,...` |
| Ports | 9092 (host mode) | listener EXTERNAL cho client ngoài Swarm |
| Volume | `${DATA_ROOT}/kafka/data:/var/lib/kafka/data` | dữ liệu log Kafka + metadata KRaft |
| Resource | limit 1 CPU / 3G, reserve 2G; heap `-Xms1536M -Xmx1536M` | 1.5G heap + phần còn lại cho overhead JVM và page cache |
| Stop grace | 60s | cho Kafka đóng log sạch |
| Healthcheck | `kafka-broker-api-versions.sh --bootstrap-server localhost:9093` | start_period 60s |
| Env | `env/kafka.common.env` + `env/kafka-N.env` | xem 3.3.1 |

#### 3.3.1 Biến Kafka (`env/kafka.common.env`)

- `CLUSTER_ID`: id KRaft, giống nhau cả 3 broker, **không đổi sau khi đã format**. Giá trị mặc định lấy lại từ compose cũ; nên tạo mới bằng `kafka-storage.sh random-uuid`.
- `KAFKA_PROCESS_ROLES=broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9094,2@kafka-2:9094,3@kafka-3:9094`.
- Listener (đổi so với compose cũ, vì cũ có `HOST://localhost:9092` không dùng được khi nhiều máy):

  | Listener | Cổng | Dùng cho | Advertised |
  |---|---|---|---|
  | INTERNAL | 9093 | broker↔broker và client trong overlay (Spark, crawler trong Swarm) | `kafka-N:9093` |
  | CONTROLLER | 9094 | quorum KRaft | (không quảng bá) |
  | EXTERNAL | 9092 | client ngoài Swarm | `<IP_WORKER_N>:9092` (sửa trong `kafka-N.env`) |
- HA: `OFFSETS_TOPIC_REPLICATION_FACTOR=3`, `TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3`, `TRANSACTION_STATE_LOG_MIN_ISR=2`, `DEFAULT_REPLICATION_FACTOR=3`, `MIN_INSYNC_REPLICAS=2`, thêm `UNCLEAN_LEADER_ELECTION_ENABLE=false` (không chấp nhận mất dữ liệu để có leader).
- `AUTO_CREATE_TOPICS_ENABLE=false` → tạo topic bằng `02_init_kafka_topics.sh`.
- `KAFKA_NUM_PARTITIONS=6` (mặc định số partition; `02_init_kafka_topics.sh` cũng tạo 2 topic với 6 partition).
- Retention `KAFKA_LOG_RETENTION_HOURS=1680` (70 ngày), segment 1 GiB, `retention.bytes` 10 GiB (tính theo từng partition), message tối đa 10 MiB. Với retention 70 ngày và 6 partition × RF 3, theo dõi dung lượng `${DATA_ROOT}/kafka/data`.
- `KAFKA_LOG_DIRS=/var/lib/kafka/data`.
- `TZ=Asia/Ho_Chi_Minh`.
- Log: image Kafka ghi ra console → xem bằng `docker service logs`, được `json-file` xoay vòng. ⚠ Không cấu hình thêm file log trong container (log4j của image `apache/kafka` mặc định chỉ console; thêm file appender cần mount log4j2 riêng, chưa làm).

### 3.4 Service Keeper (`keeper-1..3`)

- Image `${KEEPER_IMAGE}` = `clickhouse/clickhouse-keeper:26.7` (bản **không** distroless, vì healthcheck cần shell) ⚠.
- Config: Swarm config `keeper_N_config` → `/etc/clickhouse-keeper/keeper_config.xml` (thay hoàn toàn file mặc định, nên file có đủ `logger`, `listen_host`).
- `keeper_N.xml`: `server_id=N`, `tcp_port 9181` (client), raft port `9234`, `raft_configuration` đủ 3 server, `session_timeout_ms=30000`, `raft_logs_level=information` (cũ là `trace`, làm đầy đĩa), `snapshots_to_keep=3`.
- Volume: `${DATA_ROOT}/keeper/data:/var/lib/clickhouse` (log raft + snapshot), `${DATA_ROOT}/keeper/logs:/var/log/clickhouse-keeper`.
- Cổng 9181 **không publish** ra ngoài; chỉ ClickHouse trong `clickhouse-net` dùng.
- Healthcheck: gửi lệnh bốn chữ `ruok`, mong `imok`, qua `/dev/tcp` (không cần `nc`). ⚠ Cần bash trong image.
- Placement: manager `tier=keeper`, `slot == N` (chạy cùng Swarm manager nên RAM chỉ 1G).
- Resource: limit 1 CPU / 1G, reserve 512M.

### 3.5 Service ClickHouse (`clickhouse-1..3`)

- Image `${CLICKHOUSE_IMAGE}` = `clickhouse/clickhouse-server:26.7`. Compose cũ dùng `...-distroless`; distroless không có shell/entrypoint script nên các biến `CLICKHOUSE_USER/PASSWORD` có thể không có tác dụng ⚠, vì vậy đổi sang image thường.
- **Mật khẩu từ secret**: `entrypoint` bọc ngoài: đọc `/run/secrets/clickhouse_admin_username|password` vào biến `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` rồi `exec /entrypoint.sh` (entrypoint gốc của image tạo user). Cách này không phụ thuộc image có hỗ trợ `*_FILE` hay không. `$$` trong yml là escape của dấu `$`.
- Config mount (Swarm config → `/etc/clickhouse-server/...`):

  | File | Đích | Nội dung |
  |---|---|---|
  | `10-cluster.xml` | config.d | cluster `warehouse_cluster`: 1 shard, 3 replica, `internal_replication=true` |
  | `11-keeper.xml` | config.d | 3 keeper, `distributed_ddl`, `user_defined_zookeeper_path=/clickhouse/udf` (UDF replicate), `default_replica_path/name` |
  | `12-network.xml` | config.d | `listen_host 0.0.0.0`, `timezone Asia/Ho_Chi_Minh` |
  | `13-logging.xml` | config.d | log level warning, file + console, tắt trace/text/metric log, TTL 7 ngày cho query/part log, trần spill 10 GB (kế thừa `zz-low-disk.xml`) |
  | `macros/chN.xml` | config.d/20-macros.xml | `cluster`, `shard=1`, `replica=replica_N`, `interserver_http_host=clickhouse-N` |
  | `00-default-restrict.xml` | users.d | user `default` chỉ vào từ localhost |
  | `10-profile.xml` | users.d | `insert_deduplicate=1`, `distributed_ddl_task_timeout=300` |
- Ports: 8123 (HTTP/JDBC), 9000 (native), host mode. Cổng interserver 9009 chỉ trong overlay.
- Volume: `${DATA_ROOT}/clickhouse/data:/var/lib/clickhouse`, `${DATA_ROOT}/clickhouse/logs:/var/log/clickhouse-server`.
- `ulimits.nofile=262144`, `stop_grace_period 120s`.
- Resource: limit 1 CPU / 4G, reserve 3G. Đổi ở `env/stack.env`.

#### Cân đối tài nguyên

| Máy | Container | CPU limit | RAM limit | RAM reserve |
|---|---|---|---|---|
| db (2 vCPU / 8 GB) | clickhouse | 1 | 4G | 3G |
| db | kafka | 1 | 3G | 2G |
| | **Tổng** | **2 / 2 vCPU** | **7G / 8G** | 5G |
| manager (2 vCPU / 4 GB) | keeper | 1 | 1G | 512M |
| dash (1 vCPU / 2 GB) | dashboard | 1 | 1G | 512M |
| lb (1 vCPU / 2 GB) | nginx | 0.5 | 256M | 64M |

Máy db: CPU limit cộng bằng đúng 2 vCPU của máy và RAM chỉ còn 1 GB cho OS + Docker daemon, rất sát. ClickHouse 1 vCPU sẽ chậm với các truy vấn mart nặng (43 truy vấn dashboard); nếu loader bị OOM-kill, kiểm tra `docker stats` / `docker service ps`.
- Healthcheck: `wget http://127.0.0.1:8123/ping`, start_period 90s.

### 3.5b Service Dashboard (`dashboard-1..3`) và nginx (`nginx-lb`)

**Dashboard**
- Image `${DASHBOARD_IMAGE}`: build từ `deploy/swarm/dashboard/Dockerfile` bằng `scripts/04_build_push_dashboard.sh` (code `src/python/dashboard` vào `/app`, SQL `src/sql_script/clickhouse/query_dashboard` vào `/sql`), push registry. Swarm không build và worker không có mã nguồn nên không mount như compose dev. Phải điền `<REGISTRY>` trong `env/stack.env`.
- `CLICKHOUSE_HOST=clickhouse-N` (riêng từng service), phần còn lại ở `env/dashboard.env`; user/mật khẩu qua `CLICKHOUSE_USER_FILE`/`CLICKHOUSE_PASSWORD_FILE` trỏ `/run/secrets/...` (dùng lại 2 secret ClickHouse; `core/db.py` đã đọc các biến này).
- Placement: worker `tier=dash`, `slot == N`. Không publish port. Resource: 1 CPU / 1G, reserve 512M. Healthcheck `/_stcore/health`.
- Sửa dashboard: build + push image mới (đổi tag `DASHBOARD_IMAGE`) rồi `deploy.sh`.

**nginx-lb**
- `nginx.conf` qua Swarm config `nginx_conf`; `mode: global` trên node `tier=lb` (1 bản/máy). Cổng 80 (client) và 8088 (`/nginx-health`), host mode để giữ IP client thật cho `ip_hash`.
- Upstream `dashboard-1..3:8501`, `ip_hash`, `max_fails=3 fail_timeout=10s`; header Upgrade/Connection cho WebSocket; `proxy_buffering off`, `proxy_read_timeout 3600s`.
- Resource: 0.5 CPU / 256M. Điểm vào duy nhất cho client (DNS 3 bản ghi A hoặc LB cloud) chưa làm.

### 3.6 Network, config, secret

- `kafka-net`, `clickhouse-net`, `dashboard-net`: overlay, `attachable: true`, tên cố định để stack khác nối bằng `external: true`.
- Config Swarm là **bất biến**: tên là `ecom_<tên>_${CONFIG_VERSION}`. Sửa nội dung file → tăng `CONFIG_VERSION` trong `env/stack.env` (v1→v2) rồi `deploy.sh`; Swarm tạo config mới và rolling update từng service.
- Secret: `clickhouse_admin_username`, `clickhouse_admin_password` từ file `secrets/*.txt`. Muốn dùng `docker secret create`: đổi mục secret cuối yml thành `external: true`.

## 4. Biến môi trường

| File | Dùng khi | Biến chính |
|---|---|---|
| `env/stack.env` | nội suy trong yml (nạp bởi `deploy.sh`) | `STACK_NAME`, `DATA_ROOT`, `CONFIG_VERSION`, `*_IMAGE` (gồm `DASHBOARD_IMAGE`, `NGINX_IMAGE`), `*_CPUS`, `*_MEM_LIMIT/RESERVE`, `LOG_MAX_SIZE/FILE` |
| `env/kafka.common.env` | container Kafka | `CLUSTER_ID`, listener, replication, retention, heap, `TZ` |
| `env/kafka-N.env` | container Kafka N | `KAFKA_NODE_ID`, `KAFKA_ADVERTISED_LISTENERS` (**phải sửa `<IP_WORKER_N>`**) |
| `env/keeper.env` | container keeper | `TZ` |
| `env/dashboard.env` | container dashboard | `TZ`, `CLICKHOUSE_DB`, `*_FILE`, `DASHBOARD_SQL_DIR` |
| `env/clickhouse.env` | container clickhouse | `TZ`, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT` |

Không có mật khẩu trong các file env.

## 5. Secret

| Secret | File nguồn | Dùng bởi | Mount |
|---|---|---|---|
| `clickhouse_admin_username` | `secrets/clickhouse_admin_username.txt` | clickhouse-1..3, dashboard-1..3 | `/run/secrets/clickhouse_admin_username` |
| `clickhouse_admin_password` | `secrets/clickhouse_admin_password.txt` | clickhouse-1..3, dashboard-1..3 | `/run/secrets/clickhouse_admin_password` |

Keeper và Kafka không dùng secret (PLAINTEXT trong mạng overlay nội bộ; cân nhắc bật TLS/SASL nếu mở ra ngoài).

## 6. Thư mục dữ liệu trên host (theo `ROLE`)

```
/data/ecom                       (DATA_ROOT, đổi trong env/stack.env)
├─ kafka/data           uid 1000   [máy db]     log Kafka + __cluster_metadata
├─ keeper/data          uid 101    [manager]    raft log + snapshot
├─ keeper/logs          uid 101    [manager]
├─ clickhouse/data      uid 101    dữ liệu bảng, metadata, access
└─ clickhouse/logs      uid 101
```
`scripts/00_prepare_hosts.sh` tạo và chown. Thiếu thư mục thì task không chạy (Swarm không tự tạo bind mount).

## 7. Hướng dẫn triển khai (theo thứ tự)

### Bước 0. Chuẩn bị 12 máy Linux (3 manager + 9 worker)
- Docker ≥ 24 (manager có Docker Compose v2 plugin). Mở giữa các node: `2377/tcp`, `7946/tcp+udp`, `4789/udp`.
- Đồng bộ giờ và **múi giờ Việt Nam trên cả 12 máy**:
  ```bash
  sudo timedatectl set-timezone Asia/Ho_Chi_Minh
  sudo apt-get install -y chrony && sudo systemctl enable --now chrony   # hoặc systemd-timesyncd
  timedatectl        # kiểm tra: Time zone: Asia/Ho_Chi_Minh, System clock synchronized: yes
  ```
  Container cũng đặt `TZ=Asia/Ho_Chi_Minh` và ClickHouse `<timezone>`, nên `now()`, `toDate(ingested_at)` và log đều theo giờ VN.
- Mở thêm cho client ngoài Swarm (nếu có): `80` (nginx, 3 máy lb), `9092` (Kafka), `8123`, `9000` (ClickHouse) trên 3 máy db.

### Bước 1. Swarm
Cụm của bạn **đã dựng sẵn** (3 manager + 9 worker): chỉ cần chạy `docker node ls` trên một manager, thấy đủ 12 node `Ready` (3 manager, 9 worker), rồi sang Bước 2. Phần dưới chỉ dùng khi phải dựng cụm từ đầu (thêm manager: `docker swarm join-token manager`).
```bash
# manager
docker swarm init --advertise-addr <IP_MANAGER>
docker swarm join-token worker        # in lệnh join
# mỗi worker
docker swarm join --token <TOKEN> <IP_MANAGER>:2377
# manager
docker node ls
```

### Bước 2. Gán nhãn node (manager)
```bash
cd deploy/swarm
./scripts/01_label_nodes.sh keeper <m1> <m2> <m3>     # 3 manager (keeper-N)
./scripts/01_label_nodes.sh db     <w1> <w2> <w3>     # kafka-N + clickhouse-N
./scripts/01_label_nodes.sh dash   <d1> <d2> <d3>     # dashboard-N (slot nên cùng thứ tự với db)
./scripts/01_label_nodes.sh lb     <l1> <l2> <l3>     # nginx-lb
```
Tên node theo `docker node ls`; thứ tự = slot 1, 2, 3.

### Bước 3. Chuẩn bị thư mục (chạy trên TỪNG máy)
```bash
sudo ROLE=keeper ./00_prepare_hosts.sh   # 3 manager
sudo ROLE=db     ./00_prepare_hosts.sh   # 3 máy db
sudo ROLE=none   ./00_prepare_hosts.sh   # máy dash / lb (chỉ kiểm tra múi giờ)
```
(cần copy script sang từng máy, hoặc chạy các lệnh `mkdir/chown` tương ứng.)

### Bước 4. Image
Mọi node phải pull được `KAFKA_IMAGE`, `KEEPER_IMAGE`, `CLICKHOUSE_IMAGE`, `NGINX_IMAGE`. Với image công khai không cần làm gì. Nếu dùng registry riêng: `docker pull` → `docker tag` → `docker push`, đổi các biến trong `env/stack.env`, và `docker login <registry>` trên manager (deploy dùng `--with-registry-auth`).

**Image dashboard bắt buộc phải build và push** (Swarm không build, worker không có mã nguồn):
```bash
# sửa DASHBOARD_IMAGE trong env/stack.env: thay <REGISTRY>
docker login <registry>
./scripts/04_build_push_dashboard.sh     # chạy trên máy có mã nguồn dự án
```

### Bước 5. Secret và biến
```bash
cd deploy/swarm
cp secrets/clickhouse_admin_username.txt.template secrets/clickhouse_admin_username.txt
cp secrets/clickhouse_admin_password.txt.template secrets/clickhouse_admin_password.txt
# sửa mật khẩu trong file *.txt (không có xuống dòng thừa cũng được, entrypoint dùng $(cat) bỏ xuống dòng cuối)
docker run --rm apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-storage.sh random-uuid   # → CLUSTER_ID mới
# sửa env/kafka.common.env: CLUSTER_ID
# sửa env/kafka-1..3.env: thay <IP_WORKER_N> bằng IP thật
# xem lại env/stack.env: DATA_ROOT, image (kể cả <REGISTRY>), tài nguyên
```

### Bước 6. Deploy
```bash
./scripts/deploy.sh config      # xem compose đã render (kiểm tra cú pháp, không deploy)
./scripts/deploy.sh             # docker stack deploy
docker stack services ecom
docker stack ps ecom --no-trunc   # cần 15 task Running: 3 kafka + 3 keeper + 3 clickhouse + 3 dashboard + 3 nginx (≈1–3 phút)
docker service logs -f ecom_clickhouse-1
```

### Bước 7. Khởi tạo
```bash
./scripts/02_init_kafka_topics.sh          # topic product_data_changes, user_review (RF=3, min ISR=2)
./scripts/03_init_clickhouse.sh            # CREATE DATABASE ... Replicated + kiểm tra 3 replica
./scripts/03_init_clickhouse.sh ddl        # (tuỳ chọn) chạy raw→bronze→silver→gold→mart DDL từ src/sql_script/clickhouse/ddl
```
Sau đó chạy các file có `CREATE FUNCTION` còn lại (data_quality `00_dq_setup.sql`, entity_resolution) trên 1 replica để UDF vào Keeper.

### Bước 8. Kiểm tra HA
```bash
# Kafka: 3 voter
docker run --rm --network kafka-net apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9093 describe --status
# Keeper: 1 leader + 2 follower
docker run --rm --network clickhouse-net busybox sh -c 'for k in keeper-1 keeper-2 keeper-3; do echo mntr | nc $k 9181 | grep zk_server_state; done'
# nginx + dashboard
curl -s http://<IP_máy_lb>:8088/nginx-health     # ok
curl -sI http://<IP_máy_lb>/ | head -1           # 200: trang dashboard
# Thử chịu lỗi: tắt 1 máy db, produce/consume Kafka vẫn chạy, ClickHouse INSERT/SELECT trên 2 replica còn lại vẫn chạy
```

### Bước 9. Vận hành
- **Đổi cấu hình** (file trong `config/`): sửa → tăng `CONFIG_VERSION` → `./scripts/deploy.sh`. Rolling từng service, `failure_action: rollback`.
- **Đổi tài nguyên/image**: sửa `env/stack.env` → `deploy.sh`.
- **Đổi mật khẩu ClickHouse**: sửa `secrets/*.txt`, đổi tên secret (thêm hậu tố `_v2` trong yml) rồi deploy; user admin được tạo từ entrypoint chỉ lúc khởi tạo thư mục data, nên với cụm đã có dữ liệu cần thêm `ALTER USER ... IDENTIFIED BY` bằng SQL. ⚠
- **Node chết**: task bị ghim `slot=N` nên chờ node đó quay lại (không tự chuyển). Dữ liệu còn nguyên ở bind mount. Muốn thay máy khác: chuẩn bị thư mục (copy dữ liệu nếu có), gán `slot=N` cho node mới sau khi bỏ nhãn node cũ.
- **Backup**: dừng service ghi, sao chép `${DATA_ROOT}`; ClickHouse nên dùng `BACKUP DATABASE ... TO Disk/S3`; vì có 3 replica chỉ cần backup 1 replica.
- **Gỡ stack**: `./scripts/deploy.sh rm` (không xoá dữ liệu bind mount; xoá thủ công `${DATA_ROOT}` nếu muốn làm sạch, nhất là khi đổi `CLUSTER_ID`).
- **Scale/thay replica ClickHouse**: thêm service `clickhouse-4`, macros `replica_4`, thêm vào `10-cluster.xml`; `CREATE DATABASE ... Replicated` trên node mới sẽ tự tạo lại toàn bộ bảng.

## 8. Tác động tới thành phần khác (làm sau khi nối Spark / crawler / dashboard)

Chi tiết, kèm kết luận về từng file SQL: `REPLICATED_DATABASE.md` mục 5. Tóm tắt:

| Thành phần | File | Cần đổi |
|---|---|---|
| Spark raw/bronze | `src/python/ETL/a_raw/*.py`, `b_bronze/*.py` | `CLICKHOUSE_URL` `clickhouse-server:8123` → URL nhiều host/failover; `kafka.bootstrap.servers` `kafka-1:9092` → `kafka-1:9093,kafka-2:9093,kafka-3:9093`; user/password đọc từ secret |
| Crawler | `src/python/crawler/*.env.template` | `KAFKA_BROKER` → 3 broker |
| Dashboard | `src/python/dashboard` | host ClickHouse, user/password |
| SQL | `entity_resolution/load_silver_name_alias.sql` | `joinGet` + bảng Join không replicate → xem mục 5.1 trong `REPLICATED_DATABASE.md` |
| SQL còn lại | `ddl/*`, loader, mart, DQ | không đổi |
| Spark join `kafka-net`/`clickhouse-net` | compose Spark sau này | khai báo network `external: true` (tên `kafka-net`, `clickhouse-net`) |

Spark đang hardcode user/password ClickHouse và dùng user `default` trong một số script test; user `default` giờ chỉ vào từ localhost.

## 9. Điểm chưa kiểm chứng (⚠)

1. Image `clickhouse/clickhouse-server:26.7`, `clickhouse/clickhouse-keeper:26.7`, `apache/kafka:4.4.0-rc4`: tag lấy theo compose cũ (đổi `-distroless` → bản thường); kiểm tra tag tồn tại trước khi deploy.
2. Entrypoint bọc đọc secret: giả định `/entrypoint.sh` là đường dẫn entrypoint của image ClickHouse và dùng `CLICKHOUSE_USER/PASSWORD`.
3. `users.d/00-default-restrict.xml` có thể xung đột với user mà entrypoint tạo; nếu ClickHouse không lên, bỏ config `ch_users_default` khỏi yml.
4. Tự chuyển `MergeTree` → `ReplicatedMergeTree` trong Replicated database (xem `REPLICATED_DATABASE.md` mục 3.3 và 7).
5. `joinGet` với bảng Join (mục 5.1 trong `REPLICATED_DATABASE.md`).
6. Healthcheck keeper dùng bash `/dev/tcp`; Kafka healthcheck dùng `localhost:9093`.
7. Kafka không có log file riêng (chỉ console + json-file).
8. Quyền thư mục: UID Kafka 1000 và ClickHouse 101 theo image chuẩn; nếu image đổi UID, sửa `KAFKA_UID`/`CH_UID` khi chạy `00_prepare_hosts.sh`.

## 10. Troubleshooting

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Task `Pending` "no suitable node" | chưa gán nhãn `tier`/`slot` (`01_label_nodes.sh` 4 lần), hoặc worker thiếu RAM theo `reservations` | `docker node inspect <node>`; chạy `01_label_nodes.sh`; hạ `*_MEM_RESERVE` |
| Task `Rejected` "invalid mount config / bind source path does not exist" | chưa chạy `00_prepare_hosts.sh` trên worker đó | chạy script trên đúng worker |
| Kafka crash "Permission denied" trên `/var/lib/kafka/data` | sai owner thư mục | `chown -R 1000:1000 ${DATA_ROOT}/kafka` |
| Kafka báo "cluster id mismatch" | đổi `CLUSTER_ID` sau khi đã có dữ liệu | xoá `${DATA_ROOT}/kafka/data` trên cả 3 node (mất dữ liệu) hoặc khôi phục id cũ |
| Client ngoài không produce được | `<IP_WORKER_N>` sai/đóng cổng 9092 | sửa `kafka-N.env`, deploy lại |
| ClickHouse `Not enough replicas / readonly` | mất quorum Keeper | `docker service ps ecom_keeper-*`; cần ≥ 2 keeper |
| `docker stack deploy` báo biến rỗng (`DATA_ROOT`...) | chạy thẳng `docker stack deploy` | dùng `scripts/deploy.sh` |
| Sửa `config/` nhưng container không đổi | Swarm config bất biến | tăng `CONFIG_VERSION` rồi deploy |
| `dashboard-N` Pending / ImagePullBackOff, hoặc `deploy.sh` báo `<REGISTRY>` | chưa build + push image dashboard, hoặc node không pull được registry | điền `DASHBOARD_IMAGE`, `04_build_push_dashboard.sh`, `docker login` |
| Dashboard báo lỗi kết nối ClickHouse | replica `clickhouse-N` của nó đang chết (nginx không biết) | `docker service ps ecom_clickhouse-N`; người dùng dính vào dashboard-N sẽ lỗi tới khi replica lên lại |
| nginx 502 / WebSocket đứt | dashboard chưa lên, hoặc thiếu header Upgrade | xem `docker service logs ecom_nginx-lb`; kiểm tra `config/nginx/nginx.conf` |
| Hai replica ClickHouse lệch dữ liệu name_alias | bảng Join cục bộ | xem `REPLICATED_DATABASE.md` 5.1 |
