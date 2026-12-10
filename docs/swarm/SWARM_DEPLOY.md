# Triển khai Kafka + ClickHouse HA + Spark + haproxy + Dashboard + nginx trên Docker Swarm (15 máy AWS)

Thư mục cấu hình: `deploy/swarm/`. File stack: `deploy/swarm/deploy-compose.yml`.
Cơ chế nhân bản ClickHouse: [`REPLICATED_DATABASE.md`](REPLICATED_DATABASE.md).

> **Trạng thái**: toàn bộ file được viết, `docker compose config` render được nhưng **chưa deploy thử** (user tự triển khai). Các điểm chưa kiểm chứng đánh dấu ⚠ và tổng hợp ở mục 9.
> Phạm vi: Spark (master ×1 + worker ×3), Kafka ×3, ClickHouse Keeper ×3, ClickHouse ×3, haproxy ×2, Dashboard Streamlit ×2, nginx ×2. Postgres và crawler triển khai sau.
> **Chỉ nginx mở cổng ra ngoài.** Kafka, ClickHouse, Keeper, Spark, haproxy, dashboard chỉ nằm trong mạng overlay.

## 1. Topology (15 máy, nhãn node `role`)

```
 manager-1..3    (AZ 2a/2b/2c)  : spark-master (1 bản, chạy trên 1 trong 3 manager)   /data/ecom/spark/master  + EFS
 spark-wk-1..3   (AZ 2a/2b/2c)  : spark-worker-N                                       /data/ecom/spark/worker  + EFS
 storage-1..3    (AZ 2a/2b/2c)  : keeper-N + kafka-N + clickhouse-N                   /data/ecom/{keeper,kafka,clickhouse}
 haproxy-1..2    (AZ 2b/2c)     : haproxy-N     (chia tải dashboard -> clickhouse-2, clickhouse-3)
 dashboard-1..2  (AZ 2b/2c)     : dashboard-N   (Streamlit)
 nginx-1..2      (AZ 2b/2c)     : nginx-N       (phân client tới dashboard-1..2; cổng 80 + 8088 mở ra ngoài)

 client -> nginx-1|2 (:80, ip_hash) -> dashboard-1|2 -> haproxy (alias của haproxy-1|2, :8123) -> clickhouse-2|3
 Spark job (chạy trong spark-master) -> spark-worker-1..3 -> kafka-1..3 (đọc) / clickhouse-1 (ghi, JDBC)

 overlay kafka-net      : kafka-1..3, spark-master, spark-worker-1..3
 overlay clickhouse-net : keeper-1..3, clickhouse-1..3, haproxy-1..2, dashboard-1..2, spark-master, spark-worker-1..3
 overlay dashboard-net  : nginx-1..2, dashboard-1..2
 overlay spark-net      : spark-master, spark-worker-1..3 (subnet cố định, xem 3.7)
```

| Máy (nhãn `role`) | Service | CPU limit | RAM limit | RAM reserve | Máy EC2 tối thiểu |
|---|---|---|---|---|---|
| `manager-N` | `spark-master` (1 bản) | 1 | 2G | 1G | 2 vCPU / 4 GiB |
| `spark-wk-N` | `spark-worker-N` | 2 | 3G | 2G | 2 vCPU / 4 GiB |
| `storage-N` | `clickhouse-N` | 2 | 6G | 5G | |
| | `kafka-N` (heap 4G) | 1 | 6G | 4G | |
| | `keeper-N` | 1 | 2G | 1G | |
| | **tổng** | **4** | **14G** | 10G | **4 vCPU / 16 GiB** |
| `haproxy-N` | `haproxy-N` | 2 | 512M | 64M | 2 vCPU, RAM >= 1 GiB |
| `dashboard-N` | `dashboard-N` | 2 | 512M | 256M | 2 vCPU, RAM >= 1 GiB |
| `nginx-N` | `nginx-N` | 2 | 512M | 64M | 2 vCPU, RAM >= 1 GiB |

Mọi giá trị nằm ở **một file duy nhất `env/resources.env`**; đổi ở đó rồi chạy lại `scripts/deploy.sh`. (`t4g.nano` chỉ có 0,5 GiB RAM cả máy nên không chạy nổi container 512M; xem mục 9.)

HA:
- Kafka: RF=3, `min.insync.replicas=2`, controller KRaft 3 voter, mỗi broker một AZ.
- Keeper: raft 3 node trên 3 máy storage (3 AZ). Mất 1 máy storage vẫn còn quorum Keeper, Kafka và 2/3 replica ClickHouse.
- ClickHouse: 1 shard × 3 replica (Replicated database). haproxy chỉ chia tải cho clickhouse-2 và 3; clickhouse-1 phục vụ ghi từ Spark.
- haproxy: 2 bản chạy sẵn, cùng alias `haproxy` trên `clickhouse-net`; Swarm DNS trả cả hai, nên thực tế là active-active (không keepalived/VIP: hai máy khác AZ/subnet). Trong cấu hình haproxy, nếu một ClickHouse hỏng thì check `/ping` loại nó khỏi pool.
- Dashboard: 2 bản; nginx phân client bằng `ip_hash` (Streamlit giữ session + WebSocket nên 1 client phải luôn vào cùng 1 dashboard).
- nginx: 2 bản cùng cấu hình, mỗi máy publish cổng 80. Địa chỉ ngoài (tên miền Cloudflare, trỏ vào 2 IP nginx) do bạn cấu hình sau, ngoài phạm vi stack.
- Spark master: 1 bản (`node.role == manager`), `recoveryMode=FILESYSTEM` lưu trên EFS. Manager chạy master chết thì Swarm dựng lại master trên manager khác (vài chục giây đến vài phút), worker tự đăng ký lại; job streaming đang chạy phải submit lại (checkpoint trên EFS giúp chạy tiếp từ offset cũ).

Mỗi service ghim vào node bằng `node.labels.role == <tên>`. Với Kafka/ClickHouse/Keeper đây là vì dữ liệu nằm ở bind mount trên đúng máy: Swarm không được chuyển task sang máy khác. Giới hạn: nginx chỉ phát hiện dashboard chết, haproxy mới phát hiện ClickHouse chết (đã xử lý ở haproxy).

## 2. Cây thư mục và vai trò từng file

```
deploy/swarm/
├─ deploy-compose.yml                       stack Swarm (19 service, 4 overlay network, 14 config, 2 secret)
├─ env/                                     file *.env thật (các *.env.template là bản mẫu)
│  ├─ resources.env                         TOÀN BỘ CPU/RAM của cụm (+ KAFKA_HEAP, SPARK_WORKER_CORES/MEMORY)
│  ├─ stack.env                             biến nội suy ${VAR} trong yml (image, DATA_ROOT, EFS_ROOT, CONFIG_VERSION, subnet Spark, log)
│  ├─ kafka.common.env                      biến môi trường chung 3 broker
│  ├─ kafka-1.env kafka-2.env kafka-3.env   biến riêng từng broker (NODE_ID, advertised listener INTERNAL)
│  ├─ keeper.env  clickhouse.env            TZ (+ access management cho clickhouse)
│  ├─ dashboard.env                         TZ, CLICKHOUSE_HOST=haproxy, DB, đường dẫn secret, SQL dir
│  └─ spark.env                             TZ, SPARK_LOCAL_DIRS, SPARK_WORKER_OPTS (dọn work/)
├─ secrets/                                 clickhouse_admin_username.txt / _password.txt (từ *.template)
├─ dashboard/Dockerfile                     image dashboard (code + SQL đóng sẵn)
├─ spark/Dockerfile                         image Spark (spark + python-dotenv)
├─ config/
│  ├─ haproxy/haproxy.cfg                   leastconn tới clickhouse-2/3, check /ping
│  ├─ nginx/nginx.conf                      upstream dashboard-1..2, ip_hash, WebSocket
│  ├─ keeper/keeper_1.xml keeper_2.xml keeper_3.xml
│  └─ clickhouse/{config.d, macros, users.d}
├─ init/00_create_database.sql              CREATE DATABASE ... ENGINE=Replicated
└─ scripts/
   ├─ 00_prepare_hosts.sh                   thư mục bind mount + chown theo ROLE=manager|spark|storage|none (từng máy)
   ├─ 01_label_nodes.sh                     kiểm tra nhãn role đủ 15 máy (manager)
   ├─ 02_init_kafka_topics.sh               tạo topic product_data_changes, user_review
   ├─ 03_init_clickhouse.sh                 tạo Replicated DB, tuỳ chọn chạy DDL, kiểm tra replica
   ├─ 04_build_push_dashboard.sh            build (arm64) + push image dashboard
   ├─ 05_mount_efs.sh                       mount EFS + tạo thư mục Spark (3 manager + 3 spark-wk)
   ├─ 06_build_push_spark.sh                build (arm64) + push image Spark
   ├─ 07_install_disk_cleanup.sh            cron dọn thư mục Spark sót, image cũ, cảnh báo đầy đĩa (từng máy)
   └─ deploy.sh                             nạp env, render, `docker stack deploy`
```

Không file nào ngoài `deploy/swarm/` và `docs/swarm/` bị sửa (`docker-compose.yml`, `dockerfile.spark`, DDL/loader giữ nguyên).

## 3. Chi tiết `deploy-compose.yml`

### 3.1 Khác biệt so với compose thường

| Compose thường | Trong stack Swarm | Lý do |
|---|---|---|
| `container_name` | bỏ | Swarm tự đặt tên task |
| `cpus`, `mem_limit` | `deploy.resources.limits/reservations` (giá trị từ `resources.env`) | Swarm chỉ nhận cách này |
| `depends_on` | bỏ, dùng `healthcheck` + `restart_policy: any` | Swarm bỏ qua `depends_on` |
| `build:` | không có | image phải có trong registry |
| `ports` | chỉ nginx publish (`mode: host`) | không expose gì khác |
| bridge network | overlay `attachable` | giao tiếp giữa 15 máy |
| Mount cấu hình từ repo | Swarm `configs` | Swarm phân phối file tới node chạy task |
| Mật khẩu trong env | Swarm `secrets` | chỉ trong `/run/secrets` của container cần |
| 1 keeper | 3 keeper | 1 keeper là SPOF |

### 3.2 Khối dùng chung (YAML anchor, đầu file)

- `x-logging`: `json-file`, `max-size=${LOG_MAX_SIZE}` (50m), `max-file=${LOG_MAX_FILE}` (5).
- `x-kafka`, `x-keeper`, `x-clickhouse`, `x-haproxy`, `x-dashboard`, `x-nginx`, `x-spark-worker`: phần giống nhau của các instance.
- `x-*-resources`: giới hạn CPU/RAM lấy từ `env/resources.env`, dùng `${VAR:?}` nên thiếu biến thì `deploy.sh config` báo lỗi ngay.
- `x-restart`: `condition: any`, delay 10s. `x-update`: `parallelism: 1`, `order: stop-first`, `failure_action: rollback`.

### 3.3 Service Kafka (`kafka-1..3`)

| Mục | Giá trị | Ghi chú |
|---|---|---|
| Image | `${KAFKA_IMAGE}` = `apache/kafka:4.4.0-rc4` | ⚠ cần bản arm64 |
| Placement | `role == storage-N` | |
| Hostname | `kafka-N` | cần cố định vì `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9094,...` |
| Ports | không publish | client vào qua overlay `kafka-net` |
| Volume | `${DATA_ROOT}/kafka/data:/var/lib/kafka/data` | log Kafka + metadata KRaft |
| Resource | 1 CPU / 6G, reserve 4G; heap `-Xms4G -Xmx4G` | heap lấy từ `KAFKA_HEAP`, đặt qua `environment` trong yml |
| Stop grace | 60s | |
| Healthcheck | `kafka-broker-api-versions.sh --bootstrap-server localhost:9093` | start_period 60s |
| Env | `env/kafka.common.env` + `env/kafka-N.env` | xem 3.3.1 |

#### 3.3.1 Biến Kafka (`env/kafka.common.env`)

- `CLUSTER_ID`: id KRaft, giống nhau cả 3 broker, **không đổi sau khi đã format**. Nên tạo mới bằng `kafka-storage.sh random-uuid`.
- `KAFKA_PROCESS_ROLES=broker,controller`, `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-1:9094,2@kafka-2:9094,3@kafka-3:9094`.
- Listener (**không còn EXTERNAL**, vì không expose ra ngoài):

  | Listener | Cổng | Dùng cho | Advertised |
  |---|---|---|---|
  | INTERNAL | 9093 | broker↔broker và client trong overlay (Spark, crawler trong Swarm) | `kafka-N:9093` |
  | CONTROLLER | 9094 | quorum KRaft | (không quảng bá) |
- HA: `OFFSETS_TOPIC_REPLICATION_FACTOR=3`, `TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3`, `TRANSACTION_STATE_LOG_MIN_ISR=2`, `DEFAULT_REPLICATION_FACTOR=3`, `MIN_INSYNC_REPLICAS=2`, `UNCLEAN_LEADER_ELECTION_ENABLE=false`.
- `AUTO_CREATE_TOPICS_ENABLE=false` → tạo topic bằng `02_init_kafka_topics.sh`. `KAFKA_NUM_PARTITIONS=6`.
- Retention `KAFKA_LOG_RETENTION_HOURS=1680` (70 ngày), segment 1 GiB, `retention.bytes` 10 GiB (theo từng partition), message tối đa 10 MiB. Theo dõi dung lượng `${DATA_ROOT}/kafka/data` (đĩa EBS của máy storage).
- `KAFKA_LOG_DIRS=/var/lib/kafka/data`, `TZ=Asia/Ho_Chi_Minh`.
- Log: image Kafka ghi ra console → `docker service logs`, được `json-file` xoay vòng. ⚠ Không có file log Kafka riêng.

### 3.4 Service Keeper (`keeper-1..3`)

- Image `${KEEPER_IMAGE}` = `clickhouse/clickhouse-keeper:26.7` (bản **không** distroless, vì healthcheck cần shell) ⚠ cần bản arm64.
- Config: Swarm config `keeper_N_config` → `/etc/clickhouse-keeper/keeper_config.xml`.
- `keeper_N.xml`: `server_id=N`, `tcp_port 9181`, raft port `9234`, đủ 3 server, `session_timeout_ms=30000`, `raft_logs_level=information`, `snapshots_to_keep=3`.
- Volume: `${DATA_ROOT}/keeper/data:/var/lib/clickhouse`, `${DATA_ROOT}/keeper/logs:/var/log/clickhouse-keeper`. Cổng 9181 không publish.
- Healthcheck: lệnh bốn chữ `ruok` → `imok` qua `/dev/tcp`.
- Placement: `role == storage-N` (cùng máy với kafka-N và clickhouse-N). Resource: 1 CPU / 2G, reserve 1G.

### 3.5 Service ClickHouse (`clickhouse-1..3`)

- Image `${CLICKHOUSE_IMAGE}` = `clickhouse/clickhouse-server:26.7` ⚠ cần bản arm64 (Graviton2 đủ ARMv8.2).
- **Mật khẩu từ secret**: `entrypoint` bọc ngoài đọc `/run/secrets/clickhouse_admin_username|password` vào `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` rồi `exec /entrypoint.sh`. `$$` trong yml là escape của `$`.
- Config mount (Swarm config → `/etc/clickhouse-server/...`):

  | File | Đích | Nội dung |
  |---|---|---|
  | `10-cluster.xml` | config.d | cluster `warehouse_cluster`: 1 shard, 3 replica, `internal_replication=true` |
  | `11-keeper.xml` | config.d | 3 keeper, `distributed_ddl`, `user_defined_zookeeper_path=/clickhouse/udf`, `default_replica_path/name` |
  | `12-network.xml` | config.d | `listen_host 0.0.0.0`, `timezone Asia/Ho_Chi_Minh` |
  | `13-logging.xml` | config.d | log level warning, tắt trace/text/metric log, TTL 7 ngày cho query/part log, trần spill 10 GB |
  | `macros/chN.xml` | config.d/20-macros.xml | `cluster`, `shard=1`, `replica=replica_N`, `interserver_http_host=clickhouse-N` |
  | `00-default-restrict.xml` | users.d | user `default` chỉ vào từ localhost |
  | `10-profile.xml` | users.d | `insert_deduplicate=1`, `distributed_ddl_task_timeout=300` |
- Cổng 8123 (HTTP/JDBC), 9000 (native), 9009 (interserver): **không publish**, chỉ trong `clickhouse-net`.
- Volume: `${DATA_ROOT}/clickhouse/data:/var/lib/clickhouse`, `${DATA_ROOT}/clickhouse/logs:/var/log/clickhouse-server`.
- `ulimits.nofile=262144`, `stop_grace_period 120s`. Resource: 2 CPU / 6G, reserve 5G. Healthcheck `wget http://127.0.0.1:8123/ping`, start_period 90s.

### 3.5b haproxy, Dashboard, nginx

**haproxy (`haproxy-1..2`)**
- Image `${HAPROXY_IMAGE}` = `haproxy:3.0-alpine` ⚠. Config `config/haproxy/haproxy.cfg` qua Swarm config `haproxy_cfg`.
- Cả hai bản cùng alias `haproxy` trên `clickhouse-net`. `frontend :8123` → `backend clickhouse_read`: `balance leastconn`, `option httpchk GET /ping` kỳ vọng `Ok`, hai server `clickhouse-2:8123` và `clickhouse-3:8123`, `resolvers docker` + `init-addr none` để khởi động được khi ClickHouse chưa lên và phân giải lại khi task đổi IP.
- `frontend :8404` với `monitor-uri /healthz` cho healthcheck Swarm (chỉ trong overlay).

**Dashboard (`dashboard-1..2`)**
- Image `${DASHBOARD_IMAGE}`: build từ `deploy/swarm/dashboard/Dockerfile` bằng `scripts/04_build_push_dashboard.sh` (build `linux/arm64`), code `src/python/dashboard` vào `/app`, SQL vào `/sql`, push registry. Phải điền `<REGISTRY>` trong `env/stack.env`.
- `CLICKHOUSE_HOST=haproxy` (trong `env/dashboard.env`); user/mật khẩu qua `CLICKHOUSE_USER_FILE`/`CLICKHOUSE_PASSWORD_FILE` trỏ `/run/secrets/...`.
- Placement `role == dashboard-N`. Resource 2 CPU / 512M. ⚠ 512M rất sát với Streamlit + pandas; nếu bị OOM nâng `DASHBOARD_MEM_LIMIT` (và RAM máy). Healthcheck `/_stcore/health`.

**nginx (`nginx-1..2`)**
- `nginx.conf` qua Swarm config `nginx_conf`. Cổng 80 (client) và 8088 (`/nginx-health`), host mode để giữ IP client thật cho `ip_hash`. **Đây là cổng duy nhất mở ra ngoài**; mở trong security group của AWS theo nhu cầu (ví dụ chỉ dải IP Cloudflare).
- Upstream `dashboard-1..2:8501`, `ip_hash`, `max_fails=3 fail_timeout=10s`; header Upgrade/Connection cho WebSocket; `proxy_buffering off`, `proxy_read_timeout 3600s`.

### 3.5c Spark (`spark-master`, `spark-worker-1..3`)

- Image `${SPARK_IMAGE}`: build từ `deploy/swarm/spark/Dockerfile` (spark 4.2.0 + python-dotenv, như `dockerfile.spark`) bằng `scripts/06_build_push_spark.sh` (arm64), push registry.
- **spark-master**: 1 bản, `node.role == manager`. Không publish 7077/8080/4040. `SPARK_DAEMON_JAVA_OPTS=-Dspark.deploy.recoveryMode=FILESYSTEM -Dspark.deploy.recoveryDirectory=/opt/spark/recovery`. Volume: log + metrics ở `${DATA_ROOT}/spark/master/{logs,metrics}` (đĩa máy, nên 3 manager đều cần thư mục này), checkpoint `${EFS_ROOT}/spark/checkpoints` → `/opt/spark/checkpoints`, recovery `${EFS_ROOT}/spark/master_recovery` → `/opt/spark/recovery` (cả hai trên EFS). Nối `spark-net`, `kafka-net`, `clickhouse-net`.
- **spark-worker-N**: ghim `role == spark-wk-N`. Chạy `Worker --host <IP trên spark-net> --cores ${SPARK_WORKER_CORES} --memory ${SPARK_WORKER_MEMORY} spark://spark-master:7077`. Container có 3 IP (3 mạng) nên script khởi động chọn IP thuộc `${SPARK_NET_SUBNET_PREFIX}` để executor bind đúng mạng (cùng lý do alias `spark-worker-N.spark-net` ở `docker-compose.yml`). Volume: `${DATA_ROOT}/spark/worker/{logs,work,local}` trên đĩa máy; `${EFS_ROOT}/spark/checkpoints` dùng chung với master (driver ghi offsets, executor ghi state).
- Chạy job: `docker exec` vào container `spark-master` (trên manager đang chạy nó: `docker ps | grep spark-master`), rồi `spark-submit` như `COMMAND_NOTE.txt`, `--master spark://spark-master:7077`; Kafka là `kafka-1:9093,kafka-2:9093,kafka-3:9093`, ClickHouse JDBC `clickhouse-1:8123`. Mã job copy vào container như mô tả trong `CLAUDE.md` (do bạn làm).

### 3.6 Network, config, secret

- `kafka-net`, `clickhouse-net`, `dashboard-net`, `spark-net`: overlay, `attachable: true`, tên cố định.
- `spark-net` có subnet cố định `${SPARK_NET_SUBNET}` (mặc định `10.77.0.0/24`): chọn dải không trùng VPC AWS và các overlay khác (Docker tự cấp `10.0.x.0/24` cho overlay không khai báo).
- Config Swarm **bất biến**: tên `ecom_<tên>_${CONFIG_VERSION}`. Sửa nội dung file → tăng `CONFIG_VERSION` trong `env/stack.env` rồi `deploy.sh`.
- Secret: `clickhouse_admin_username`, `clickhouse_admin_password` từ file `secrets/*.txt`.

### 3.7 EFS

Chỉ checkpoint và trạng thái recovery của Spark nằm trên EFS (`EFS_ROOT=/mnt/efs/ecom`); mọi thứ khác (cấu hình, dữ liệu, log) nằm trên đĩa của chính máy đó. EFS mount trên 3 manager + 3 spark-wk bằng `scripts/05_mount_efs.sh` (NFSv4.1, `nfs-common`); security group của EFS phải mở TCP 2049 cho 6 máy này. ⚠ Checkpoint trên NFS chậm hơn đĩa cục bộ.

## 4. Biến môi trường

| File | Dùng khi | Biến chính |
|---|---|---|
| `env/resources.env` | nội suy trong yml | mọi `*_CPUS`, `*_MEM_LIMIT/RESERVE`, `KAFKA_HEAP`, `SPARK_WORKER_CORES/MEMORY` |
| `env/stack.env` | nội suy trong yml | `STACK_NAME`, `DATA_ROOT`, `EFS_ROOT`, `CONFIG_VERSION`, `*_IMAGE`, `SPARK_NET_SUBNET(_PREFIX)`, `LOG_MAX_SIZE/FILE` |
| `env/kafka.common.env` | container Kafka | `CLUSTER_ID`, listener, replication, retention, `TZ` |
| `env/kafka-N.env` | container Kafka N | `KAFKA_NODE_ID`, `KAFKA_ADVERTISED_LISTENERS` (không còn IP) |
| `env/keeper.env`, `env/clickhouse.env` | container tương ứng | `TZ`, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT` |
| `env/dashboard.env` | container dashboard | `TZ`, `CLICKHOUSE_HOST`, `CLICKHOUSE_DB`, `*_FILE`, `DASHBOARD_SQL_DIR` |
| `env/spark.env` | container Spark | `TZ`, `SPARK_LOCAL_DIRS`, `SPARK_WORKER_OPTS` |

Không có mật khẩu trong các file env.

## 5. Secret

| Secret | File nguồn | Dùng bởi | Mount |
|---|---|---|---|
| `clickhouse_admin_username` | `secrets/clickhouse_admin_username.txt` | clickhouse-1..3, dashboard-1..2 | `/run/secrets/clickhouse_admin_username` |
| `clickhouse_admin_password` | `secrets/clickhouse_admin_password.txt` | clickhouse-1..3, dashboard-1..2 | `/run/secrets/clickhouse_admin_password` |

Keeper và Kafka không dùng secret (PLAINTEXT trong overlay nội bộ). Spark đang hardcode user/password ClickHouse trong job.

## 6. Thư mục trên host (theo `ROLE`)

```
/data/ecom                       (DATA_ROOT)
├─ kafka/data           uid 1000   [storage]   log Kafka + __cluster_metadata
├─ keeper/{data,logs}   uid 101    [storage]   raft log + snapshot
├─ clickhouse/{data,logs} uid 101  [storage]
├─ spark/master/{logs,metrics,local} uid 185 [manager]
└─ spark/worker/{logs,work,local} uid 185 [spark-wk]
/mnt/efs/ecom/spark/{checkpoints,master_recovery}   uid 185  [manager + spark-wk, trên EFS]
```
`scripts/00_prepare_hosts.sh` và `05_mount_efs.sh` tạo và chown. Thiếu thư mục thì task không chạy (Swarm không tự tạo bind mount).

## 6b. Spill và dung lượng đĩa

Bối cảnh (`docs/DISK_USAGE_REPORT.md`): ở máy dev Windows, Spark spill vào `/tmp` trong `docker_data.vhdx`; file xoá rồi mà vhdx không tự co. **Trên AWS không có vấn đề vhdx**: file xoá xong thì ext4 trên EBS dùng lại chỗ ngay, không cần nén. Nhưng volume EBS có kích thước cố định và **không tự co**, nên điều cần làm là spill ghi đúng chỗ, dọn file sót và cảnh báo trước khi đầy.

| Thành phần | Spill / dữ liệu tạm đi đâu | Ghi chú |
|---|---|---|
| Executor (`spark-worker-N`) | `SPARK_LOCAL_DIRS=/opt/spark/local` -> bind mount `${DATA_ROOT}/spark/worker/local` (đĩa máy spark-wk) | Executor xoá khi app kết thúc bình thường |
| Driver (`spark-submit` chạy trong `spark-master`) | cùng biến -> bind mount `${DATA_ROOT}/spark/master/local` (đĩa máy manager) | trước đây thiếu mount (đã sửa) |
| `work/app-*` của worker | `${DATA_ROOT}/spark/worker/work` | `spark.worker.cleanup` xoá app đã dừng sau 3 ngày (`env/spark.env`) |
| Thư mục `blockmgr-*`/`spark-*` sót (executor bị kill/OOM, worker restart) | `.../local` | **không tự xoá**: `scripts/07_install_disk_cleanup.sh` dọn |
| Checkpoint + recovery master | EFS | EFS tính tiền theo GB đang dùng và tự co khi xoá file; không cần làm gì |
| ClickHouse spill | `${DATA_ROOT}/clickhouse/data/tmp`, trần 10 GB (`13-logging.xml`) | xoá ngay khi query kết thúc |
| Log container | json-file 50m × 5 mỗi container | |
| Kafka | `${DATA_ROOT}/kafka/data`, giữ 70 ngày, `retention.bytes` 10 GiB/partition | theo dõi `df` máy storage |
| Image Docker cũ | `/var/lib/docker` mọi máy | `07_install_disk_cleanup.sh` prune image không dùng cũ hơn 7 ngày |

**Khuyến nghị: gắn volume EBS riêng cho `/data/ecom`** (không bắt buộc). Nếu `/data/ecom` nằm chung đĩa gốc, một job spill lớn (hoặc Kafka/ClickHouse) làm đầy đĩa sẽ làm hỏng cả Docker daemon và OS của máy đó. Với đĩa riêng thì chỉ dữ liệu đó lỗi, máy vẫn chạy. `00_prepare_hosts.sh` in cảnh báo nếu `/data/ecom` cùng đĩa với `/` và in dung lượng trống; tạo và gắn volume do bạn làm trên AWS. Chọn cỡ đủ: EBS không tự co (chỉ tăng cỡ được, không giảm).

**Dọn tự động:** `sudo ./scripts/07_install_disk_cleanup.sh` trên từng máy cài cron hằng ngày (03:17) làm 3 việc: xoá thư mục con của `spark/*/local` không có file nào sửa trong `SPARK_LOCAL_TTL_DAYS` (3) ngày; `docker image prune` image không dùng cũ hơn `IMAGE_PRUNE_AGE_HOURS` (168); ghi cảnh báo syslog (`journalctl -t ecom-disk`) khi đĩa chứa `/data/ecom` dùng quá `DISK_WARN_PERCENT` (80%). Ngưỡng ở `env/resources.env`; `DRY_RUN=1` xem trước. Chưa có cảnh báo gửi ra ngoài (mail/CloudWatch): cần agent giám sát riêng.

**Giảm spill từ phía job** (hiệu quả hơn dọn dẹp): `--executor-memory` không vượt `SPARK_WORKER_MEMORY` (2g); không dùng `dropDuplicates` trên key gần như duy nhất (đã từng spill 16,6 GB), loại trùng ngay trong câu đọc ClickHouse như loader bronze product (`CLAUDE.md`).

## 7. Hướng dẫn triển khai (theo thứ tự)

### Bước 0. Chuẩn bị 15 máy
- Docker ≥ 24 (manager có Docker Compose v2 plugin, và buildx nếu build image tại đó). Mở giữa các node (security group): `2377/tcp`, `7946/tcp+udp`, `4789/udp`. MTU của overlay trên AWS (1500) thường ổn.
- Đồng bộ giờ và **múi giờ Việt Nam trên cả 15 máy**:
  ```bash
  sudo timedatectl set-timezone Asia/Ho_Chi_Minh
  sudo apt-get install -y chrony && sudo systemctl enable --now chrony
  timedatectl        # Time zone: Asia/Ho_Chi_Minh, System clock synchronized: yes
  ```
- Mở ra internet **chỉ** cổng `80` (và `8088` nếu cần health check) trên 2 máy nginx.
- Mọi máy phải là arm64 (Graviton); image phải có bản `linux/arm64` (mục 9).

### Bước 1. Swarm và nhãn
Cụm đã dựng sẵn với nhãn `role`. Trên một manager:
```bash
docker node ls                  # 15 node Ready (3 manager)
cd deploy/swarm && ./scripts/01_label_nodes.sh      # kiểm tra đủ 15 nhãn role, không trùng
# nếu thiếu: docker node update --label-add role=storage-1 <tên-node>
```

### Bước 2. Thư mục trên TỪNG máy
```bash
sudo ROLE=manager ./00_prepare_hosts.sh   # manager-1..3
sudo ROLE=spark   ./00_prepare_hosts.sh   # spark-wk-1..3
sudo ROLE=storage ./00_prepare_hosts.sh   # storage-1..3
sudo ROLE=none    ./00_prepare_hosts.sh   # haproxy, dashboard, nginx (chỉ kiểm tra múi giờ)
sudo ./07_install_disk_cleanup.sh         # mọi máy: cron dọn Spark local sót + image cũ + cảnh báo đầy đĩa (mục 6b)
```
(copy script sang từng máy, hoặc chạy các lệnh `mkdir/chown` tương ứng.)

### Bước 3. EFS (3 manager + 3 spark-wk)
```bash
# tạo EFS trong cùng VPC, mount target ở 3 AZ, security group mở TCP 2049 cho 6 máy
sudo EFS_ID=fs-0123456789abcdef0 ./scripts/05_mount_efs.sh
```

### Bước 4. Image
Mọi node phải pull được `KAFKA_IMAGE`, `KEEPER_IMAGE`, `CLICKHOUSE_IMAGE`, `NGINX_IMAGE`, `HAPROXY_IMAGE`. Image công khai không cần làm gì (nhưng cần có bản arm64). **Dashboard và Spark phải build và push**:
```bash
# sửa DASHBOARD_IMAGE, SPARK_IMAGE trong env/stack.env: thay <REGISTRY>
docker login <registry>
./scripts/04_build_push_dashboard.sh     # máy có mã nguồn + buildx, build linux/arm64
./scripts/06_build_push_spark.sh
```
Trên manager cũng `docker login <registry>` (deploy dùng `--with-registry-auth`).

### Bước 5. Secret và biến
```bash
cd deploy/swarm
for f in env/*.env.template; do [ -e "${f%.template}" ] || cp "$f" "${f%.template}"; done   # tạo file *.env thật nếu chưa có
cp secrets/clickhouse_admin_username.txt.template secrets/clickhouse_admin_username.txt
cp secrets/clickhouse_admin_password.txt.template secrets/clickhouse_admin_password.txt
docker run --rm apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-storage.sh random-uuid   # → CLUSTER_ID mới
# sửa env/kafka.common.env: CLUSTER_ID ; env/resources.env: CPU/RAM theo máy EC2 thực tế
# xem lại env/stack.env: DATA_ROOT, EFS_ROOT, image (kể cả <REGISTRY>), SPARK_NET_SUBNET
```

### Bước 6. Deploy
```bash
./scripts/deploy.sh config      # xem compose đã render (kiểm tra, không deploy)
./scripts/deploy.sh             # docker stack deploy
docker stack services ecom
docker stack ps ecom --no-trunc   # cần 19 task Running: 3 kafka + 3 keeper + 3 clickhouse + 2 haproxy + 2 dashboard + 2 nginx + 1 spark-master + 3 spark-worker
docker service logs -f ecom_clickhouse-1
```

### Bước 7. Khởi tạo
```bash
./scripts/02_init_kafka_topics.sh          # topic product_data_changes, user_review (RF=3, min ISR=2)
./scripts/03_init_clickhouse.sh            # CREATE DATABASE ... Replicated + kiểm tra 3 replica
./scripts/03_init_clickhouse.sh ddl        # (tuỳ chọn) chạy raw→bronze→silver→gold→mart DDL
```
Sau đó chạy các file có `CREATE FUNCTION` còn lại (data_quality `00_dq_setup.sql`, entity_resolution) trên 1 replica để UDF vào Keeper.

### Bước 8. Kiểm tra
```bash
docker run --rm --network kafka-net apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9093 describe --status
docker run --rm --network clickhouse-net busybox sh -c 'for k in keeper-1 keeper-2 keeper-3; do echo mntr | nc $k 9181 | grep zk_server_state; done'
# haproxy -> 2 ClickHouse (từ trong overlay)
docker run --rm --network clickhouse-net busybox wget -qO- http://haproxy:8123/ping       # Ok.
# nginx + dashboard (từ ngoài, IP máy nginx)
curl -s http://<IP_nginx>:8088/nginx-health     # ok
curl -sI http://<IP_nginx>/ | head -1           # 200: trang dashboard
# Spark: UI master chỉ trong overlay; kiểm tra worker đã đăng ký
docker service logs ecom_spark-master 2>&1 | grep -i "Registering worker"
# Thử chịu lỗi: tắt 1 máy storage, Kafka/ClickHouse vẫn chạy; tắt 1 máy haproxy, dashboard vẫn đọc được
```

### Bước 9. Vận hành
- **Đổi cấu hình** (file trong `config/`): sửa → tăng `CONFIG_VERSION` → `./scripts/deploy.sh`.
- **Đổi tài nguyên**: sửa `env/resources.env` → `deploy.sh`. **Đổi image**: sửa `env/stack.env` → `deploy.sh`.
- **Đổi mật khẩu ClickHouse**: xem ghi chú cũ: user admin chỉ được tạo lúc khởi tạo thư mục data; với cụm đã có dữ liệu cần `ALTER USER ... IDENTIFIED BY`. ⚠
- **Node chết**: task Kafka/Keeper/ClickHouse bị ghim theo `role` nên chờ node đó quay lại (không tự chuyển); dữ liệu còn nguyên ở đĩa. spark-master tự chuyển sang manager khác; haproxy, dashboard, nginx, spark-worker cũng chờ máy của chúng.
- **Backup**: ClickHouse dùng `BACKUP DATABASE ... TO Disk/S3`; chỉ cần 1 replica. EBS snapshot cho đĩa `/data/ecom`.
- **Gỡ stack**: `./scripts/deploy.sh rm` (không xoá dữ liệu bind mount hay EFS).
- **Thêm replica ClickHouse**: thêm service `clickhouse-4`, macros `replica_4`, thêm vào `10-cluster.xml`.

## 8. Tác động tới thành phần khác

Chi tiết kèm kết luận về từng file SQL: `REPLICATED_DATABASE.md` mục 5. Tóm tắt:

| Thành phần | File | Cần đổi |
|---|---|---|
| Spark raw/bronze | `src/python/ETL/a_raw/*.py`, `b_bronze/*.py` | `CLICKHOUSE_URL` → `jdbc:clickhouse://clickhouse-1:8123/...`; `kafka.bootstrap.servers` → `kafka-1:9093,kafka-2:9093,kafka-3:9093` (listener INTERNAL, không còn 9092); user/password từ secret |
| Crawler | `src/python/crawler/*.env.template` | `KAFKA_BROKER` → 3 broker `:9093`; crawler phải chạy **trong** Swarm (join `kafka-net`) vì Kafka không expose ra ngoài |
| Dashboard | `src/python/dashboard` | đã cấu hình qua `env/dashboard.env` |
| SQL | `entity_resolution/load_silver_name_alias.sql` | `joinGet` + bảng Join không replicate → `REPLICATED_DATABASE.md` 5.1 |
| SQL còn lại | `ddl/*`, loader, mart, DQ | không đổi |

Không có đường vào Kafka/ClickHouse từ ngoài cụm: truy cập bằng `docker run --network ...` hoặc `docker exec` trên máy chạy container, hoặc job Spark trong cụm. Dashboard luôn đi qua haproxy tới `clickhouse-2/3`; ghi dữ liệu (Spark) vào `clickhouse-1`.

## 9. Điểm chưa kiểm chứng (⚠)

1. **Kiến trúc arm64**: các tag `apache/kafka:4.4.0-rc4`, `clickhouse/clickhouse-server:26.7`, `clickhouse/clickhouse-keeper:26.7`, `nginx:alpine3.24-perl`, `haproxy:3.0-alpine`, `spark:4.2.0-scala2.13-java21-python3-ubuntu` phải có manifest `linux/arm64`; kiểm tra bằng `docker buildx imagetools inspect <image>` trước khi deploy. `04_` và `06_` build `linux/arm64`, trên máy x86 cần QEMU/binfmt.
2. **RAM máy nhỏ**: `t4g.nano` (0,5 GiB) không chạy nổi container 512M của haproxy/dashboard/nginx; máy cần >= 1-2 GiB. Streamlit 512M có thể OOM (nâng `DASHBOARD_MEM_LIMIT`). Máy storage dùng 14G/16 GiB. Máy T4g là burstable: hết CPU credit thì CPU tụt về baseline, và chế độ `unlimited` mặc định tính thêm tiền.
3. **Alias `haproxy` dùng chung 2 service**: giả định Swarm DNS trả IP của cả hai task (round-robin) và loại task đã chết. Nếu chỉ trả 1 thì đổi sang một service `haproxy` 2 replica (cần nhãn nhóm chung) hoặc để dashboard-N trỏ haproxy-N.
4. **Worker chọn IP theo prefix `spark-net`**: giả định `hostname -i` liệt kê IP overlay và image Spark có `hostname`, `grep`, `tr`. `SPARK_NET_SUBNET` không được trùng VPC.
5. **Spark master recovery trên EFS** (FILESYSTEM): worker đăng ký lại sau khi master mới lên; job đang chạy phải submit lại.
6. **Checkpoint Structured Streaming trên EFS/NFS**: ghi file nhỏ qua NFS chậm hơn đĩa cục bộ; cần đo.
7. Entrypoint bọc đọc secret ClickHouse; `users.d/00-default-restrict.xml` có thể xung đột với user entrypoint tạo (nếu ClickHouse không lên, bỏ config `ch_users_default`).
8. Tự chuyển `MergeTree` → `ReplicatedMergeTree` trong Replicated database (`REPLICATED_DATABASE.md` 3.3 và 7); `joinGet` với bảng Join (5.1).
9. Healthcheck keeper dùng bash `/dev/tcp`; Kafka dùng `localhost:9093`; Kafka không có log file riêng.
10. UID thư mục: Kafka 1000, ClickHouse 101, Spark 185 theo image chuẩn; nếu khác, đặt `KAFKA_UID`/`CH_UID`/`SPARK_UID` khi chạy script.
11. Spark user có tạo được `/opt/spark/local` hay không (mount `spark/master/local` giải quyết); TTL 3 ngày của `07_install_disk_cleanup.sh` có phù hợp job streaming dài không; cần `cron` trên Debian.
12. haproxy không phải active/standby thật (active-active qua DNS Swarm); failover của nginx phụ thuộc cấu hình Cloudflare của bạn.

## 10. Troubleshooting

| Triệu chứng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Task `Pending` "no suitable node" | thiếu nhãn `role` (`01_label_nodes.sh`), hoặc thiếu RAM theo `reservations` | `docker node inspect <node>`; hạ `*_MEM_RESERVE` trong `resources.env` |
| Task `Rejected` "bind source path does not exist" | chưa chạy `00_prepare_hosts.sh` hoặc `05_mount_efs.sh` trên máy đó | chạy script đúng `ROLE` trên máy đó |
| spark-master `Rejected` trên 1 manager | manager đó chưa có `/data/ecom/spark/master/*` hoặc chưa mount EFS | `ROLE=manager` + `05_mount_efs.sh` trên cả 3 manager |
| Kafka crash "Permission denied" | sai owner thư mục | `chown -R 1000:1000 ${DATA_ROOT}/kafka` |
| Kafka "cluster id mismatch" | đổi `CLUSTER_ID` sau khi có dữ liệu | xoá `${DATA_ROOT}/kafka/data` trên cả 3 node (mất dữ liệu) hoặc khôi phục id cũ |
| ClickHouse `Not enough replicas / readonly` | mất quorum Keeper | `docker service ps ecom_keeper-*`; cần ≥ 2 keeper |
| `deploy.sh` báo biến thiếu (`KAFKA_HEAP`...) | thiếu giá trị trong `env/resources.env` | bổ sung biến |
| Sửa `config/` nhưng container không đổi | Swarm config bất biến | tăng `CONFIG_VERSION` rồi deploy |
| `dashboard-N`/`spark-*` Pending, ImagePull lỗi, hoặc `deploy.sh` báo `<REGISTRY>` | chưa build + push image, hoặc image không có bản arm64, hoặc không pull được registry | điền `DASHBOARD_IMAGE`/`SPARK_IMAGE`, chạy `04_`/`06_`, `docker login`; `exec format error` nghĩa là image sai kiến trúc |
| Đĩa máy đầy / Docker lỗi ghi | spill Spark, Kafka hoặc log làm đầy đĩa chung với `/` | `df -h /data/ecom`; chạy `ecom-disk-clean`; gắn EBS riêng (mục 6b) |
| Task bị kill, `OOMKilled` | limit RAM quá nhỏ (nhất là dashboard 512M) | nâng `*_MEM_LIMIT` trong `resources.env` (và RAM máy) |
| Dashboard báo lỗi kết nối ClickHouse | haproxy chưa lên, hoặc cả clickhouse-2/3 chết | `docker service ps ecom_haproxy-1`; haproxy log; `wget http://haproxy:8123/ping` trong overlay |
| nginx 502 / WebSocket đứt | dashboard chưa lên, hoặc thiếu header Upgrade | `docker service logs ecom_nginx-1`; xem `config/nginx/nginx.conf` |
| Worker đăng ký nhưng shuffle "Connection refused" | worker bind sai IP (không phải IP `spark-net`) | xem log worker, kiểm tra `SPARK_NET_SUBNET_PREFIX` khớp subnet |
| Hai replica ClickHouse lệch dữ liệu name_alias | bảng Join cục bộ | `REPLICATED_DATABASE.md` 5.1 |
