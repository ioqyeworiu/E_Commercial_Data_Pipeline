# Hướng dẫn triển khai stack lên cụm Docker Swarm (15 máy AWS)

> Đây là bản chạy được theo từng máy. Chưa thử trên cụm thật nên mỗi bước có lệnh kiểm tra để biết đã xong chưa. `<...>` là chỗ bạn điền.
>
> Tài liệu kỹ thuật đầy đủ: [`SWARM_DEPLOY.md`](SWARM_DEPLOY.md).

## Mục lục

- [A. Chuẩn bị file và đăng nhập](#a-chuẩn-bị-file-và-đăng-nhập)
- [B. Từng máy](#b-từng-máy-sudo-chạy-trên-chính-máy-đó)
- [C. Image và registry](#c-image-trên-máy-bạn-có-buildx-và-registry)
- [D. Secret và biến](#d-secret-và-biến-trên-manager-trong-swarm)
- [E. Deploy](#e-deploy-trên-manager)
- [F. Khởi tạo dữ liệu](#f-khởi-tạo-dữ-liệu-trên-manager)
- [G. Kiểm tra](#g-kiểm-tra)
- [H. Chạy job Spark](#h-chạy-job-spark)
- [Các lỗi hay gặp](#các-lỗi-hay-gặp)
- [Điểm chưa kiểm chứng](#điểm-chưa-kiểm-chứng)

---

## A. Chuẩn bị file và đăng nhập

### A1. Đưa thư mục `deploy/swarm` lên máy

- **Manager:** cần đủ cả thư mục, vì `deploy.sh` đọc `secrets/` và `config/` ở đây.
- **Các máy còn lại:** chỉ cần `scripts/00_prepare_hosts.sh`, `scripts/05_mount_efs.sh`, `scripts/07_install_disk_cleanup.sh`, cùng `env/stack.env` và `env/resources.env` (script 07 đọc hai file này).

```bash
# từ máy bạn, cho từng máy (ví dụ storage-1)
rsync -av deploy/swarm/ admin@<IP_storage-1>:~/swarm/
```

### A2. Tên node và nhãn (trên một manager)

```bash
docker node ls                    # 15 node Ready, 3 manager
cd ~/swarm && bash scripts/01_label_nodes.sh
```

Bạn cần thấy `OK` cho cả 15 tên (`manager-1..3`, `dashboard-1..2`, `nginx-1..2`, `spark-wk-1..3`, `storage-1..3`, `haproxy-1..2`). Nếu `THIẾU` thì gán nhãn:

```bash
docker node update --label-add role=storage-1 <HOSTNAME trong docker node ls>
```

### A3. Các điều kiện AWS phải xong trước

- [ ] Security group giữa 15 máy mở `2377/tcp`, `7946/tcp+udp`, `4789/udp`.
- [ ] **EFS** (chỉ 3 manager + 3 spark-wk dùng):
  - [ ] Tạo EFS ở `ap-southeast-2`, **cùng VPC** với cụm; ghi lại ID `fs-...`.
  - [ ] Có mount target ở **mọi AZ/subnet** chứa 6 máy trên (thiếu AZ nào thì máy ở AZ đó treo khi mount).
  - [ ] Security group của mount target: inbound TCP `2049`, nguồn là security group của các máy cụm.
  - [ ] VPC bật `DNS resolution` và `DNS hostnames` (script mount qua tên `fs-xxx.efs.ap-southeast-2.amazonaws.com`).
  - [ ] File system policy **không** bật "enforce in-transit encryption" hay IAM authorization (script mount NFSv4.1 thuần, không TLS).
  - [ ] Máy có đường ra internet (public IP hoặc NAT) để `apt` cài `nfs-common`.
- [ ] Chỉ 2 máy nginx mở cổng `80` (và `8088`) ra ngoài.
- [ ] Nên gắn EBS riêng cho `/data/ecom` trên storage và spark-wk, mount **trước** khi chạy bước B.

---

## B. Từng máy (sudo, chạy trên chính máy đó)

Chạy 2 lệnh này trên **cả 15 máy**:

```bash
sudo timedatectl set-timezone Asia/Ho_Chi_Minh
sudo apt-get install -y chrony cron nfs-common && sudo systemctl enable --now chrony cron
```

Rồi chạy lệnh theo nhóm máy (trong `~/swarm`):

| Máy | Lệnh | Kết quả mong đợi |
|---|---|---|
| `manager-1..3` | `sudo ROLE=manager bash scripts/00_prepare_hosts.sh` | liệt kê `/data/ecom/spark/master/{logs,metrics,local}` |
| `spark-wk-1..3` | `sudo ROLE=spark bash scripts/00_prepare_hosts.sh` | `/data/ecom/spark/worker/{logs,work,local}` |
| `storage-1..3` | `sudo ROLE=storage bash scripts/00_prepare_hosts.sh` | `keeper`, `kafka`, `clickhouse` |
| haproxy, dashboard, nginx | `sudo ROLE=none bash scripts/00_prepare_hosts.sh` | `OK (ROLE=none...)` |
| **cả 15 máy** | `sudo bash scripts/07_install_disk_cleanup.sh` | `OK: /etc/cron.d/ecom-disk` |

> [!NOTE]
> Nếu thấy `WARN: /data/ecom nằm cùng đĩa với /` thì bạn chưa gắn EBS riêng. Việc đó không bắt buộc, nhưng khi đĩa đầy thì Docker và OS của máy cũng hỏng theo.

### EFS (chỉ 3 manager + 3 spark-wk)

Kiểm tra kết nối trước (các điều kiện EFS ở [A3](#a3-các-điều-kiện-aws-phải-xong-trước) phải xong):

```bash
getent hosts fs-xxxxxxxx.efs.ap-southeast-2.amazonaws.com   # phải ra IP
nc -zv <IP vừa ra> 2049                                      # phải "succeeded"
```

Mount:

```bash
sudo EFS_ID=fs-xxxxxxxx bash scripts/05_mount_efs.sh
findmnt /mnt/efs && ls -ld /mnt/efs/ecom/spark/*     # thấy checkpoints và master_recovery, owner 185
```

Kiểm tra chia sẻ giữa các máy:

```bash
# trên manager-1
sudo touch /mnt/efs/ecom/.efs-test
# trên spark-wk-1 (phải thấy file), rồi xoá
ls -l /mnt/efs/ecom/.efs-test && sudo rm /mnt/efs/ecom/.efs-test
```

> [!TIP]
> Nếu treo ở lệnh `mount`, nguyên nhân thường là security group EFS chưa mở `2049`, hoặc AZ của máy chưa có mount target. Nếu `getent` không ra IP thì VPC chưa bật DNS hostnames.

> [!IMPORTANT]
> Phải mount EFS xong trên cả 6 máy **trước bước E**. Nếu `/mnt/efs/ecom/spark/...` chưa có, Swarm từ chối task spark-master và spark-worker ("bind source path does not exist").

---

## C. Image (trên máy bạn, có buildx) và registry

1. Tạo repository trên ECR (hoặc registry khác) cho `ecom-dashboard` và `spark-custom`.
2. Sửa `env/stack.env`: thay `<REGISTRY>` trong `DASHBOARD_IMAGE` và `SPARK_IMAGE`. Với ECR, mẫu là `<account>.dkr.ecr.ap-southeast-2.amazonaws.com/ecom-dashboard:v1`.
3. Đăng nhập và build (hai script build `linux/arm64`):

   ```bash
   aws ecr get-login-password --region ap-southeast-2 | docker login --username AWS --password-stdin <account>.dkr.ecr.ap-southeast-2.amazonaws.com
   bash scripts/04_build_push_dashboard.sh
   bash scripts/06_build_push_spark.sh
   ```

   Nếu máy bạn là x86, cài QEMU một lần:

   ```bash
   docker run --privileged --rm tonistiigi/binfmt --install arm64
   ```

4. Kiểm tra các image công khai có bản arm64:

   ```bash
   docker buildx imagetools inspect apache/kafka:4.4.0-rc4
   ```

   Chạy tương tự với `clickhouse/clickhouse-server:26.7`, `clickhouse/clickhouse-keeper:26.7`, `nginx:alpine3.24-perl`, `haproxy:3.0-alpine` và `spark:4.2.0-scala2.13-java21-python3-ubuntu`. Các tag này chưa được kiểm chứng. Tag nào không có thì sửa trong `env/stack.env`.

5. Trên **manager sẽ chạy deploy**, cũng đăng nhập registry bằng lệnh `docker login` ở trên.

> [!WARNING]
> Với ECR, token hết hạn sau 12 giờ. Một task bị restart sau thời gian đó có thể không pull được image.

---

## D. Secret và biến (trên manager, trong `~/swarm`)

```bash
for f in env/*.env.template; do [ -e "${f%.template}" ] || cp "$f" "${f%.template}"; done
cp secrets/clickhouse_admin_username.txt.template secrets/clickhouse_admin_username.txt
cp secrets/clickhouse_admin_password.txt.template secrets/clickhouse_admin_password.txt
nano secrets/clickhouse_admin_username.txt secrets/clickhouse_admin_password.txt   # điền thật
docker run --rm apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-storage.sh random-uuid
```

Lệnh cuối chạy trên manager Graviton nên image phải có arm64 (chưa kiểm chứng, xem bước C). Sửa tiếp:

| File | Việc cần làm |
|---|---|
| `env/kafka.common.env` | dán `CLUSTER_ID=<uuid>`. Cả 3 broker dùng chung giá trị này. |
| `env/resources.env` | chỉnh theo RAM và CPU thật của từng loại máy. |
| `env/stack.env` | kiểm tra `DATA_ROOT`, `EFS_ROOT`, và `SPARK_NET_SUBNET` (`10.77.0.0/24`, đổi nếu trùng dải VPC). |

---

## E. Deploy (trên manager)

```bash
bash scripts/deploy.sh config | head -50     # lỗi "thiếu biến" nghĩa là thiếu trong resources.env/stack.env
bash scripts/deploy.sh
watch -n 5 'docker stack services ecom'
docker stack ps ecom --no-trunc | grep -v Running    # liệt kê task chưa lên
```

Mục tiêu là **19 task `Running`**, mất khoảng 1–3 phút (ClickHouse có thể lâu hơn do `start_period: 90s`). Nếu task lỗi, xem lý do trong cột `ERROR`; bảng xử lý ở [cuối tài liệu](#các-lỗi-hay-gặp).

---

## F. Khởi tạo dữ liệu (trên manager)

```bash
bash scripts/02_init_kafka_topics.sh     # tạo 2 topic, RF 3, min ISR 2
bash scripts/03_init_clickhouse.sh       # tạo Replicated database + kiểm tra 3 replica
bash scripts/03_init_clickhouse.sh ddl   # (tuỳ chọn) tạo bảng raw → mart
```

Sau đó chạy các file SQL có `CREATE FUNCTION` còn lại (`00_dq_setup.sql`, entity_resolution) trên một replica.

---

## G. Kiểm tra

```bash
# Kafka: 3 voter
docker run --rm --network kafka-net apache/kafka:4.4.0-rc4 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9093 describe --status

# Keeper: 1 leader + 2 follower
docker run --rm --network clickhouse-net busybox sh -c 'for k in keeper-1 keeper-2 keeper-3; do echo mntr | nc $k 9181 | grep zk_server_state; done'

# haproxy -> ClickHouse
docker run --rm --network clickhouse-net busybox wget -qO- http://haproxy:8123/ping    # Ok.

# nginx + dashboard (từ ngoài)
curl -s http://<IP_nginx-1>:8088/nginx-health     # ok
curl -sI http://<IP_nginx-1>/ | head -1           # 200
curl -sI http://<IP_nginx-2>/ | head -1

# Spark worker đã đăng ký
docker service logs ecom_spark-master 2>&1 | grep -i "Registering worker"    # 3 dòng
```

**Thử chịu lỗi:** tắt một máy storage (Kafka, ClickHouse vẫn chạy), tắt một máy haproxy (dashboard vẫn đọc được).

---

## H. Chạy job Spark

Job chạy bên trong container `spark-master`, không phải từ ngoài.

```bash
docker ps | grep spark-master              # chạy trên manager đang giữ nó (kiểm tra bằng docker service ps ecom_spark-master)
docker exec -it <container_id> bash
```

Copy mã job vào container như trong `CLAUDE.md`, rồi `spark-submit --master spark://spark-master:7077 ...`.

> [!IMPORTANT]
> Mã job phải dùng Kafka `kafka-1:9093,kafka-2:9093,kafka-3:9093` và ClickHouse `clickhouse-1:8123`. Mã hiện tại đang trỏ `kafka-1:9092` và `clickhouse-server:8123`, nên sẽ không chạy nếu không đổi.

---

## Các lỗi hay gặp

| Triệu chứng | Cách xử lý |
|---|---|
| `deploy.sh` báo "cpus: must be a string" | Bản `deploy.sh` cũ còn pipe qua `docker compose config`. Chép lại `scripts/deploy.sh` mới lên manager rồi chạy lại. |
| `Pending` "no suitable node" | Thiếu nhãn `role`, hoặc máy không đủ RAM so với `*_MEM_RESERVE`. Chạy `01_label_nodes.sh`, hoặc hạ reserve trong `resources.env`. |
| `Rejected` "bind source path does not exist" | Chưa chạy `00` trên đúng máy đó. spark-master cần `ROLE=manager` **và** EFS trên cả 3 manager. |
| `exec format error` | Image sai kiến trúc (không có arm64), cần build lại hoặc đổi tag. |
| Không pull được image | Chưa `docker login` trên manager, hoặc token ECR hết hạn (login lại, `deploy.sh` lại). |
| `OOMKilled` | Nâng `*_MEM_LIMIT` trong `resources.env`. Dashboard 512M rất sát. |
| ClickHouse `readonly` | Mất quorum Keeper, cần ít nhất 2 keeper sống (`docker service ps ecom_keeper-1`). |
| nginx `502` | Dashboard chưa lên, xem `docker service logs ecom_dashboard-1`. |
| Worker Spark `Connection refused` khi shuffle | Worker bind sai IP, kiểm tra `SPARK_NET_SUBNET_PREFIX` trong `stack.env` khớp subnet của `spark-net`. |

## Điểm chưa kiểm chứng

Bốn chỗ chưa kiểm chứng và có thể phát sinh lỗi lúc chạy thật:

1. Alias `haproxy` dùng chung cho 2 service trong DNS của Swarm.
2. Cách worker Spark chọn IP trên `spark-net` bằng `hostname -i`.
3. Entrypoint đọc secret của ClickHouse.
4. File cấu hình `users.d/00-default-restrict.xml` có thể xung đột với user mà entrypoint tạo (nếu ClickHouse không lên thì bỏ config đó).

> Chạy tới bước nào lỗi thì lấy `docker stack ps ecom --no-trunc` hoặc `docker service logs` của service đó để xem tiếp.
