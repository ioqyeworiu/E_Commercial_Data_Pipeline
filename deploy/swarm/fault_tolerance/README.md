# Phiếu thử nghiệm khả năng chịu lỗi: stack Swarm `ecom`

Phiếu này dùng để làm theo từng bước và **điền kết quả** cho cụm Docker Swarm trong `deploy/swarm/deploy-compose.yml` (15 máy, 19 service).

Mỗi ca thử gồm: cách gây lỗi, lệnh quan sát, kết quả mà thiết kế dự báo, và một bảng trống để điền. Số liệu điền vào bảng (giây gián đoạn, bản ghi mất hoặc trùng) lấy từ bộ công cụ `ft.sh` trong thư mục này, không đo bằng tay.

> [!WARNING]
> Các ca thử gây lỗi **thật** cho cả cụm: dừng ClickHouse, Kafka, Keeper và tắt máy. Dữ liệu thử nằm riêng, gồm database `ft_test`, topic `ft_probe` và `ft_stream`, và thư mục `_ft` trên EFS, nên không đụng tới `ecommercial_warehouse`. Tuy vậy, **đừng chạy khi crawler hoặc job thật đang chạy**, trừ khi bạn chấp nhận chúng bị ảnh hưởng.

Thời gian: khoảng 4–6 giờ cho cả phiếu. Có thể chia làm nhiều buổi vì kết quả của một lượt thử nằm trong `results/<lượt>/` cho tới khi chạy `cleanup`.

## Mục lục

- [0. Thông tin chung](#0-thông-tin-chung-điền)
- [1. Bộ công cụ](#1-bộ-công-cụ)
- [2. Tiêu chí đánh giá](#2-tiêu-chí-đánh-giá)
- [3. Kỳ vọng theo thiết kế](#3-kỳ-vọng-theo-thiết-kế)
- [4. Chuẩn bị](#4-chuẩn-bị)
- [5. Các ca thử](#5-các-ca-thử)
  - [A. Swarm](#a-swarm) · [B. haproxy](#b-haproxy) · [C. Dashboard và nginx](#c-dashboard-và-nginx) · [D. ClickHouse](#d-clickhouse) · [E. Keeper](#e-clickhouse-keeper) · [F. Kafka](#f-kafka) · [G. Spark](#g-spark) · [H. Máy / AZ](#h-máy--az)
- [6. Kiểm tra cuối và dọn dẹp](#6-kiểm-tra-cuối-và-dọn-dẹp)
- [7. Tổng hợp kết quả](#7-tổng-hợp-kết-quả-điền)
- [Phụ lục](#phụ-lục)

---

## 0. Thông tin chung (điền)

| Mục | Giá trị |
|---|---|
| Ngày thử | |
| Người thử | |
| Commit (`git rev-parse --short HEAD`) | |
| `CONFIG_VERSION` (`env/stack.env`) | |
| Mã lượt thử (`results/.current`) | |
| Manager dùng để chạy `ft.sh` | |
| Có LB / Cloudflare trước 2 nginx? | ☐ Không ☐ Có: ……… |

Loại máy EC2 (vCPU / RAM):

| Nhóm | Loại EC2 | Ghi chú |
|---|---|---|
| manager-1..3 | | |
| spark-wk-1..3 | | |
| storage-1..3 | | |
| haproxy / dashboard / nginx | | |

Bảng node. Lấy từ `./ft.sh status swarm`:

| role | hostname | IP private | AZ | IP public (nếu có) |
|---|---|---|---|---|
| manager-1 | | | | |
| manager-2 | | | | |
| manager-3 | | | | |
| spark-wk-1 | | | | |
| spark-wk-2 | | | | |
| spark-wk-3 | | | | |
| storage-1 | | | | |
| storage-2 | | | | |
| storage-3 | | | | |
| haproxy-1 | | | | |
| haproxy-2 | | | | |
| dashboard-1 | | | | |
| dashboard-2 | | | | |
| nginx-1 | | | | |
| nginx-2 | | | | |

---

## 1. Bộ công cụ

### 1.1 Thư mục

```
fault_tolerance/
├─ README.md          phiếu này
├─ ft.sh              lệnh duy nhất cần gọi: ./ft.sh <lệnh>
├─ lib/               common (cấu hình, hàm chung) · setup · status · probes · fault · spark · report
├─ sql/               create_database · create_tables · drop_database · status_replica · compare · spark_gaps
├─ spark/             ft_stream.py (job streaming thử) · submit.sh (spark-submit trong container spark-master)
└─ results/           mỗi lượt thử 1 thư mục: log probe, marks.log, status trước/sau từng ca, outage.txt
```

`ft.sh` đọc `../env/stack.env` (image, `EFS_ROOT`, `STACK_NAME`) và `../secrets/` (user và mật khẩu ClickHouse), giống `scripts/03_init_clickhouse.sh`. Mọi lệnh tới Kafka và ClickHouse chạy trong container tạm gắn vào overlay (`kafka-net`, `clickhouse-net`), nên manager không cần cài thêm gì.

### 1.2 Đưa lên manager

Chạy trên laptop, cho **ít nhất 2 manager** (FT-02 và FT-61b tắt một manager, nên cần manager khác để điều khiển):

```bash
rsync -av deploy/swarm/ <user>@<IP_manager>:~/swarm/          # cần cả env/ và secrets/
ssh <user>@<IP_manager> 'cd ~/swarm/fault_tolerance && chmod +x ft.sh spark/submit.sh && ./ft.sh help'
```

Trên laptop chỉ dùng `./ft.sh web …` và `./ft.sh outage web …`, chạy bằng Git Bash, chỉ cần `curl`.

### 1.3 Các lệnh

| Lệnh | Việc |
|---|---|
| `setup` | Tạo `ft_test` trên cả 3 replica cùng 2 bảng, 2 topic (RF 3, min ISR 2), chép job Spark và thông tin đăng nhập lên EFS |
| `prepull` | Kéo sẵn `docker:cli` lên mọi node (dùng cho `kill`) và image Spark lên 3 manager |
| `status [swarm kafka keeper ch haproxy spark]` | Ảnh chụp sức khoẻ, lưu vào `results/<lượt>/status/` |
| `where [svc\|all]` | Service đang ở node nào, IP, VIP, lệnh gây lỗi mẫu |
| `probes start\|stop\|logs` · `watch` | Probe đọc/ghi ClickHouse (mục 1.4). `watch` xem trực tiếp |
| `web <IP1> [IP2]` | **Laptop**: đo `/_stcore/health` qua từng nginx mỗi giây |
| `begin FT-xx` · `end` | Mở và đóng một ca: mốc thời gian, status trước/sau, báo cáo gián đoạn |
| `mark "<nhãn>"` | Ghi mốc thời gian cho thao tác làm tay (tắt máy, stop docker…) |
| `down <svc…>` · `up <svc…>` | Dừng có kiểm soát (scale 0) và bật lại (scale 1), tự ghi mốc |
| `kill <svc>` | Giả lập crash: `docker kill` trên đúng node qua một job Swarm, tự ghi mốc. Swarm tự dựng lại task |
| `sql <clickhouse-N> "…"` | Chạy SQL trên một replica, hoặc `./ft.sh sql clickhouse-1 <<'SQL' … SQL` |
| `kafka-load [topic] [n] [msg/s]` | Producer `acks=all`, idempotent, chạy nền |
| `kafka-check [topic]` | Đã xác nhận / có trong topic → **mất bao nhiêu**. Leader và ISR từng partition |
| `ch-compare` | Số dòng và checksum trên 3 replica → **khớp/lệch, mất, trùng** |
| `spark-submit` · `spark-stop` · `spark-log` · `spark-gaps` | Điều khiển job `ft_stream` và đo khoảng nghỉ của stream |
| `outage <read\|write\|web> [FT-xx]` | Các khoảng FAIL liên tiếp: bắt đầu, kết thúc, số giây, cách mốc gần nhất bao lâu |
| `collect` · `cleanup` | Gom kết quả vào `results/<lượt>.tar.gz`. Xoá dữ liệu thử (hỏi xác nhận) |

Tên service là tên trong `deploy-compose.yml`, không có tiền tố stack: `clickhouse-2`, `kafka-1`, `haproxy-1`, `spark-worker-2`…

### 1.4 Probe đo gì

```
laptop  ── ft.sh web ───► nginx-1|2 :80 ─► dashboard ─► (haproxy ─► clickhouse-2|3)
manager ── ft-read ─────► haproxy:8123  "SELECT hostName()"   mỗi giây  (đúng đường dashboard đọc)
        ── ft-write ────► clickhouse-1  INSERT 1 dòng (seq++)  mỗi giây  (đúng đường Spark/ETL ghi)
        ── ft-kload-* ──► kafka-1..3:9093  perf-test acks=all              (khi chạy kafka-load)
spark-master ── ft_stream ► topic ft_stream ─► clickhouse-1 ft_test.spark_sink    (nhóm G)
```

Mỗi dòng log probe có dạng `<epoch> OK|FAIL <chi tiết>`. Ở probe đọc, chi tiết gồm **replica nào trả lời** (`clickhouse-2`/`-3`) và **VIP nào được dùng** (`via=`, để kiểm chứng alias `haproxy`).

Một **khoảng gián đoạn** là chuỗi FAIL liên tiếp, tính từ FAIL đầu tiên tới OK đầu tiên sau đó. Độ phân giải khoảng 1–4 giây.

### 1.5 Quy trình một ca

```bash
./ft.sh begin FT-30          # mốc BEGIN + status_before
./ft.sh down clickhouse-2    # gây lỗi (tự ghi mốc)
./ft.sh watch                # quan sát, Ctrl+C để thoát (probe vẫn chạy)
./ft.sh up clickhouse-2      # khôi phục (tự ghi mốc)
./ft.sh end                  # mốc END + status_after + báo cáo gián đoạn read/write -> results/<lượt>/FT-30/outage.txt
```

`end` in sẵn lệnh để chạy trên laptop, ví dụ `./ft.sh outage web <từ> <đến>`, lấy số gián đoạn phía người dùng. Mỗi lần chỉ gây **một** lỗi. Chờ `./ft.sh status` xanh trở lại rồi mới sang ca sau.

---

## 2. Tiêu chí đánh giá

| Chỉ số | Lấy từ |
|---|---|
| **Gián đoạn** (giây, số lần FAIL) phía đọc, ghi và web | `./ft.sh end`, `./ft.sh outage …` |
| **Phát hiện**: từ mốc gây lỗi tới khi hệ thống phản ứng (haproxy loại backend, leader mới…) | log haproxy trong `status haproxy`, `status kafka/keeper`, cột "sau mốc … N s" |
| **Tự hồi phục**: từ mốc `up` hoặc bật máy tới khi `status` xanh lại | `status_after.log`, `status` lặp lại |
| **Mất dữ liệu**: bản ghi đã được xác nhận mà không còn | `kafka-check`, `ch-compare` |
| **Trùng / lệch**: bản ghi trùng, 3 replica khác nhau | `ch-compare` |

Kết luận mỗi ca theo 4 mức:

- **ĐẠT**: hệ thống tiếp tục phục vụ (gián đoạn trong mức dự báo), không mất dữ liệu đã xác nhận, tự hồi phục.
- **ĐẠT MỘT PHẦN**: vẫn phục vụ và không mất dữ liệu, nhưng gián đoạn hoặc thao tác khôi phục vượt dự báo (ví dụ phải làm tay).
- **KHÔNG ĐẠT**: thiết kế nói chịu được nhưng thực tế ngừng phục vụ hoặc mất dữ liệu.
- **GIỚI HẠN THIẾT KẾ**: hỏng **đúng như** thiết kế dự báo (vượt số bản chịu được, hoặc chạm điểm chết đơn đã biết). Ghi lại để minh chứng giới hạn, không phải lỗi.

---

## 3. Kỳ vọng theo thiết kế

| Thành phần | Số bản | Chịu mất | Cơ chế | Giới hạn / điểm chết đơn đã biết |
|---|---|---|---|---|
| Swarm manager | 3 | 1 | Raft của Swarm | Mất 2: không quản lý được cụm (container vẫn chạy) |
| Kafka (broker + controller KRaft) | 3 | 1 | RF 3, `min.insync.replicas=2`, `acks=all`, unclean election tắt | Mất 2: mất quorum, ngừng ghi |
| ClickHouse Keeper | 3 | 1 | Raft | Mất 2: bảng Replicated thành readonly |
| ClickHouse | 1 shard × 3 replica | đọc: 1 trong ch2/ch3; ghi: **0** | Replicated database + ReplicatedMergeTree | **Ghi chỉ qua `clickhouse-1`** (Spark/ETL trỏ cứng). **Đọc chỉ qua ch2/ch3** (haproxy không có ch1) |
| haproxy | 2 | 1 (?) | Hai service cùng alias DNS `haproxy` | ⚠ Chưa kiểm chứng alias dùng chung khi một service còn 0 task |
| dashboard | 2 | 1 | nginx `ip_hash` + `proxy_next_upstream` | Bị chuyển sang bản kia thì mất session Streamlit |
| nginx | 2 | 0 (tự động) | 2 IP public riêng | Không có LB phía trước thì client ở IP chết mất truy cập |
| spark-master | 1 | tự dời sang manager khác | Swarm + `recoveryMode=FILESYSTEM` trên EFS | **Driver chạy trong container spark-master**: master chết thì job chết, phải submit lại |
| spark-worker | 3 | 2 | Task retry, checkpoint trên EFS | |

---

## 4. Chuẩn bị

### P1. Cụm khoẻ và database đủ 3 replica

```bash
./ft.sh status
```

- [ ] `19/19 service đủ bản chạy`, không có task `!!`.
- [ ] Kafka: `CurrentVoters` đủ 3, under-replicated = 0. Keeper: 1 leader và 2 follower.
- [ ] Cột `DATABASES` của **cả 3** dòng ClickHouse có `ecommercial_warehouse:Replicated`.

> [!IMPORTANT]
> `scripts/03_init_clickhouse.sh` chỉ chạy `CREATE DATABASE … ENGINE=Replicated` trên `clickhouse-1`. Với engine Replicated, **mỗi server phải tự tạo database** thì mới tham gia. Nếu `clickhouse-2/3` thiếu database thì dashboard (đọc qua haproxy tới ch2/ch3) sẽ lỗi. Sửa như sau: chạy cùng file trên 2 replica còn lại, chúng sẽ tự kéo bảng và dữ liệu từ Keeper:
>
> ```bash
> for h in clickhouse-2 clickhouse-3; do ./ft.sh sql $h < ../init/00_create_database.sql; done
> ```

- [ ] (Cho nhóm C) Bảng mart đã tồn tại (`bash ../scripts/03_init_clickhouse.sh ddl`) để dashboard mở được trang. Có dữ liệu thì càng dễ nhìn.

### P2. Tài nguyên Spark (bắt buộc cho nhóm G)

`env/resources.env` hiện đặt `SPARK_WORKER_MEMORY=256m`. Spark đòi mỗi executor (và driver) ít nhất khoảng 470 MB heap, nên **không job nào chạy được** với cấu hình này. Ngoài ra `SPARK_WORKER_MEM_LIMIT=512G` có vẻ gõ nhầm, và spark-master 1G phải chứa cả master lẫn driver.

Nếu máy spark-wk và manager có ít nhất 2 GiB RAM, sửa thành:

```
SPARK_WORKER_MEMORY=600m          # executor 500m phải lọt
SPARK_WORKER_MEM_LIMIT=1536M      # JVM worker + executor 500m + off-heap
SPARK_MASTER_MEM_LIMIT=1536M      # master + driver (spark-submit chạy trong container này)
```

rồi chạy `bash ../scripts/deploy.sh`. Nếu máy nhỏ hơn thì **bỏ qua nhóm G** và ghi lý do vào mục 7.

- [ ] Đã sửa và deploy lại / ☐ Bỏ qua nhóm G, lý do: ………

### P3. Máy và đồng hồ

- [ ] Trên **mọi node**: `systemctl is-enabled docker` ra `enabled` (cần cho FT-70/71, máy bật lại thì task tự chạy).
- [ ] `timedatectl` cho thấy `System clock synchronized: yes` (chrony). Mốc thời gian giữa các máy mới so được với nhau.
- [ ] `./ft.sh prepull`: kéo `docker:cli` lên mọi node và image Spark lên 3 manager, để thời gian đo không bao gồm thời gian pull.

### P4. Dữ liệu thử và probe

```bash
./ft.sh setup              # mọi dòng OK; cả 3 replica thấy probe/spark_sink = ReplicatedMergeTree
./ft.sh probes start
./ft.sh watch              # thấy read OK (clickhouse-2/-3 luân phiên) và write OK, Ctrl+C
```

Trên laptop, trong `deploy/swarm/fault_tolerance`, mở một cửa sổ Git Bash và **giữ chạy suốt buổi thử**:

```bash
./ft.sh web <IP_public_nginx-1> <IP_public_nginx-2>
```

### FT-00 · Đường nền (không gây lỗi)

Để probe chạy 5 phút mà không làm gì:

```bash
./ft.sh begin FT-00
sleep 300
./ft.sh end
```

Kỳ vọng: 0 FAIL ở read, write và web. Đây là mức nhiễu nền: nếu nền đã có FAIL thì các ca sau phải trừ đi.

| Chỉ số | Giá trị |
|---|---|
| read: OK / FAIL, phân bố ch2/ch3 | |
| write: OK / FAIL, `ms` điển hình | |
| web IP1 / IP2: FAIL | |
| **Kết luận** | ☐ ĐẠT ☐ KHÔNG ĐẠT |

---

## 5. Các ca thử

Thứ tự đi từ ít phá tới nhiều phá. Trước mỗi ca, `./ft.sh status` phải xanh.

### A. Swarm

#### FT-01 · Container crash, Swarm tự dựng lại (`nginx-2`)

- **Mục tiêu:** đo thời gian Swarm tự hồi phục một task bị kill.
- **Kỳ vọng:** task mới chạy trên đúng máy nginx-2 sau khoảng 10 s (`restart_policy.delay: 10s`) cộng thời gian khởi động nginx. Web qua IP nginx-2 gián đoạn khoảng 10–20 s. IP nginx-1 không ảnh hưởng.

```bash
./ft.sh begin FT-01
./ft.sh kill nginx-2
sleep 40
docker service ps ecom_nginx-2 | head -3      # 1 task Failed + 1 task Running
./ft.sh end
# laptop: ./ft.sh outage web <từ> <đến>   (lệnh in ở cuối 'end')
```

| Chỉ số | Giá trị |
|---|---|
| T0 kill | |
| Task mới Running lúc | |
| Gián đoạn web IP nginx-2 (s / FAIL) | |
| Web IP nginx-1 | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-02 · Mất manager đang là Leader của Swarm

- **Mục tiêu:** cụm vẫn quản lý được khi mất 1/3 manager.
- **Chuẩn bị:** `./ft.sh status swarm` để biết máy nào là `LEADER`, `./ft.sh where spark-master`. Chạy `ft.sh` trên **một manager khác**.
- **Kỳ vọng:** Raft bầu Leader mới trong vài giây. `docker node ls` vẫn chạy trên 2 manager còn lại. Máy bị tắt chuyển `Down` sau khoảng 10–30 s. Probe read, write và web không ảnh hưởng. Nếu spark-master ở máy đó thì nó dời sang manager khác (xem thêm FT-61b).

```bash
./ft.sh begin FT-02
./ft.sh mark "stop docker <hostname Leader>"
#   trên máy Leader:  sudo systemctl stop docker.socket docker
sleep 60; docker node ls                      # Leader mới, máy cũ Down
./ft.sh status swarm spark
#   bật lại trên máy đó:  sudo systemctl start docker
./ft.sh mark "start docker <hostname>"
sleep 60; ./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Leader cũ → Leader mới | |
| Máy cũ thành `Down` sau (s) | |
| Gián đoạn read / write / web | |
| spark-master có dời không? sau bao lâu? | |
| Máy về `Ready` + `Reachable` sau khi bật (s) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

### B. haproxy

#### FT-10 · Mất `haproxy-1` (kiểm chứng alias dùng chung ⚠)

- **Mục tiêu:** dashboard vẫn đọc được qua haproxy-2.
- **Chuẩn bị:** `./ft.sh status haproxy` để ghi `haproxy` phân giải ra những IP nào và VIP của từng haproxy.
- **Kỳ vọng thiết kế:** đọc tiếp qua haproxy-2, không hoặc rất ít FAIL.
- **Rủi ro ⚠:** nếu DNS vẫn trả VIP của haproxy-1 (service còn tồn tại nhưng 0 task) thì khoảng một nửa số truy vấn lỗi (`via=` là VIP của haproxy-1) cho tới khi bật lại. Khi đó ghi KHÔNG ĐẠT.

```bash
./ft.sh begin FT-10
./ft.sh down haproxy-1
sleep 60
./ft.sh status haproxy          # alias còn trả VIP của haproxy-1 không?
./ft.sh probes logs read 30     # FAIL đi qua VIP nào?
#   mở dashboard trên trình duyệt, chuyển vài trang
./ft.sh up haproxy-1
sleep 30; ./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| `haproxy` → IP trước / trong / sau | |
| Gián đoạn read (s, số FAIL, tỉ lệ FAIL) | |
| FAIL đi qua VIP nào | |
| Dashboard trên trình duyệt | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-11 · Mất `haproxy-2`

Làm giống FT-10 với `haproxy-2`.

| Chỉ số | Giá trị |
|---|---|
| `haproxy` → IP trước / trong / sau | |
| Gián đoạn read (s, số FAIL, tỉ lệ FAIL) | |
| Dashboard trên trình duyệt | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

### C. Dashboard và nginx

#### FT-20 · Mất bản dashboard đang phục vụ laptop

- **Chuẩn bị:** vì `ip_hash`, laptop luôn vào cùng một dashboard. Tìm bản đó như sau: `docker service logs --since 2m ecom_nginx-1 2>&1 | tail -3` cho ra `upstream=<IP>:8501`, rồi so với IP trên `dashboard-net` trong `./ft.sh where dashboard-1` và `./ft.sh where dashboard-2`. Mở dashboard trên trình duyệt.
- **Kỳ vọng:** nginx chuyển sang bản kia (`proxy_next_upstream error timeout`, `max_fails=3 fail_timeout=10s`, `resolve` với `valid=10s`). Web lỗi ≤ khoảng 10 s, có thể 0. Trang Streamlit báo "Connecting…" rồi tải lại và **mất session** (bộ lọc về mặc định). Khi bật lại, `ip_hash` có thể đưa laptop về bản cũ và mất session thêm một lần.

```bash
./ft.sh begin FT-20
./ft.sh down dashboard-1          # hoặc dashboard-2: bản khớp upstream
sleep 60                          # quan sát trình duyệt
./ft.sh up dashboard-1
sleep 60; ./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Bản bị tắt (dashboard-1/2) | |
| Gián đoạn web IP1 / IP2 (s / FAIL) | |
| Trình duyệt: tự kết nối lại? mất session? | |
| Khi bật lại: có bị chuyển về bản cũ? | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-21 · Mất `nginx-1` (GIỚI HẠN nếu không có LB phía trước)

- **Kỳ vọng:** IP nginx-1 lỗi kết nối (`http=000`) suốt thời gian down. IP nginx-2 không ảnh hưởng. Không có gì tự chuyển client sang IP kia, trừ khi có LB hoặc Cloudflare health-check phía trước (đã ghi ở mục 0).

```bash
./ft.sh begin FT-21
./ft.sh down nginx-1
sleep 60
./ft.sh up nginx-1
sleep 20; ./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Gián đoạn web IP nginx-1 (s) | |
| Web IP nginx-2 | |
| Có cơ chế chuyển client tự động? | |
| **Kết luận** | ☐ ĐẠT ☐ GIỚI HẠN ☐ KHÔNG ĐẠT |
| Ghi chú | |

### D. ClickHouse

#### FT-30 · Mất `clickhouse-2` (replica đọc)

- **Mục tiêu:** haproxy tự loại replica hỏng và dashboard đọc tiếp qua clickhouse-3.
- **Kỳ vọng:**
  - haproxy loại ch2 sau ≤ khoảng 15 s (`inter 5s`, `fall 3`; DNS của ch2 mất cũng làm server vào MAINT).
  - Với `retries 2` và `option redispatch`, read có thể không FAIL lần nào. Sau đó read chỉ còn thấy `clickhouse-3`.
  - Ghi không ảnh hưởng.
  - Bật lại: ch2 healthy (khởi động tới 90 s), rồi vào lại pool sau `rise 2` (khoảng 10 s).

```bash
./ft.sh begin FT-30
./ft.sh down clickhouse-2
sleep 60; ./ft.sh status haproxy ch       # log haproxy: "clickhouse_read/ch2 ... DOWN"
./ft.sh up clickhouse-2
sleep 150; ./ft.sh status haproxy ch      # ch2 UP lại, QUEUE = 0
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| T0 down | |
| haproxy báo ch2 DOWN lúc (cách T0 bao nhiêu s) | |
| Gián đoạn read (s / FAIL) | |
| Gián đoạn web | |
| ch2 vào lại pool (cách mốc `up` bao nhiêu s) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-31 · Replica bắt kịp dữ liệu và DDL bị lỡ (`clickhouse-3`)

- **Mục tiêu:** replica tắt một lúc rồi bật lại tự nhận đủ dữ liệu ghi và bảng mới tạo trong lúc nó vắng mặt.
- **Kỳ vọng:**
  - `CREATE TABLE` vẫn thành công trên ch1 và ch2. ch3 báo `NULL`/timeout vì đang tắt.
  - Bật lại: ch3 tự áp DDL (có bảng `ddl_probe`) và tải các part còn thiếu. `QUEUE` về 0 trong vài chục giây. `ch-compare` KHỚP.

```bash
./ft.sh begin FT-31
./ft.sh down clickhouse-3
sleep 120                                      # ft-write vẫn ghi vào clickhouse-1
./ft.sh sql clickhouse-1 <<'SQL'
SET distributed_ddl_task_timeout = 15, distributed_ddl_output_mode = 'null_status_on_timeout';
CREATE TABLE ft_test.ddl_probe (x UInt32) ENGINE = ReplicatedMergeTree ORDER BY x;
INSERT INTO ft_test.ddl_probe SELECT number FROM numbers(1000);
SQL
./ft.sh up clickhouse-3
#   chờ clickhouse-3 healthy rồi lặp lại tới khi QUEUE = 0, ghi thời điểm
./ft.sh status ch
./ft.sh sql clickhouse-3 "SELECT count() FROM ft_test.ddl_probe"     # 1000
./ft.sh ch-compare                                                     # 3 replica KHỚP
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Số dòng ft-write ghi trong lúc ch3 tắt | |
| Kết quả `CREATE TABLE` khi ch3 tắt | |
| ch3 healthy lúc / QUEUE = 0 lúc (bắt kịp mất bao lâu) | |
| `ddl_probe` trên ch3 | |
| `ch-compare` | ☐ KHỚP ☐ LỆCH |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-32 · Mất `clickhouse-1` (GIỚI HẠN: đường ghi duy nhất)

- **Kỳ vọng:**
  - Mọi INSERT vào clickhouse-1 lỗi suốt thời gian down. Spark/ETL đang trỏ cứng clickhouse-1 sẽ dừng.
  - Đọc qua haproxy không ảnh hưởng.
  - Ghi tay vào clickhouse-2 **vẫn được**: cụm vẫn nhận ghi, chỉ thiếu đường chuyển đổi tự động. ch1 bật lại tự nhận các dòng đó.

```bash
./ft.sh begin FT-32
./ft.sh down clickhouse-1
sleep 60                                       # ft-write FAIL, ft-read OK
./ft.sh sql clickhouse-2 "INSERT INTO ft_test.probe (ts, run, seq, writer) SELECT now64(3), 'manual-ch2', number, 'clickhouse-2' FROM numbers(500)"
./ft.sh up clickhouse-1
sleep 150
./ft.sh sql clickhouse-1 "SELECT count() FROM ft_test.probe WHERE run = 'manual-ch2'"   # 500
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Gián đoạn write (s / FAIL) | |
| Gián đoạn read | |
| Ghi tay vào ch2 | ☐ được ☐ lỗi |
| ch1 có đủ 500 dòng sau khi bật lại | |
| **Kết luận** | ☐ GIỚI HẠN (đúng dự báo) ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-33 · Mất cả `clickhouse-2` và `clickhouse-3` (GIỚI HẠN: đường đọc)

- **Kỳ vọng:** đọc lỗi toàn bộ (haproxy không còn backend, trả 503) và dashboard báo lỗi, **dù clickhouse-1 vẫn sống**, vì ch1 không nằm trong pool. Ghi tiếp tục. Bật lại thì 2 replica bắt kịp.

```bash
./ft.sh begin FT-33
./ft.sh down clickhouse-2 clickhouse-3
sleep 60                                       # ft-read FAIL http=503, ft-write OK
./ft.sh up clickhouse-2 clickhouse-3
sleep 150; ./ft.sh ch-compare
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Gián đoạn read (s), mã lỗi | |
| Gián đoạn web / dashboard | |
| Write trong lúc đó | |
| `ch-compare` sau khi bật lại | |
| **Kết luận** | ☐ GIỚI HẠN (đúng dự báo) ☐ KHÔNG ĐẠT |
| Ghi chú | |

### E. ClickHouse Keeper

#### FT-40 · Mất Keeper đang là leader

- **Chuẩn bị:** `./ft.sh status keeper` để biết keeper nào là `leader`.
- **Kỳ vọng:**
  - 2 keeper còn lại bầu leader mới trong vài giây.
  - ClickHouse đang nối vào keeper chết sẽ tự nối sang keeper khác (session 30 s). Write có thể lỗi vài giây (connection loss), không có READONLY kéo dài.
  - Read không ảnh hưởng.

```bash
./ft.sh begin FT-40
./ft.sh down keeper-N                          # N = leader
sleep 60; ./ft.sh status keeper ch
./ft.sh up keeper-N
sleep 60; ./ft.sh status keeper
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Leader cũ → leader mới, sau (s) | |
| Gián đoạn write (s / FAIL), lỗi gặp | |
| READONLY > 0 lúc nào? | |
| keeper-N quay lại là follower sau (s) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-41 · Mất 2 Keeper (GIỚI HẠN)

- **Kỳ vọng:** mất quorum nên bảng Replicated thành readonly. INSERT và DDL lỗi. SELECT qua haproxy vẫn OK. Bật lại thì tự hồi phục và không mất dòng đã báo OK.

```bash
./ft.sh begin FT-41
./ft.sh down keeper-1 keeper-2
sleep 90; ./ft.sh status keeper ch             # READONLY > 0, ft-write FAIL
./ft.sh up keeper-1 keeper-2
sleep 90; ./ft.sh status keeper ch
./ft.sh ch-compare
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Lỗi write gặp (mã / thông điệp) | |
| Read trong lúc đó | |
| Write OK trở lại sau mốc `up` (s) | |
| `ch-compare`: mất dòng đã OK? | |
| **Kết luận** | ☐ GIỚI HẠN (đúng dự báo) ☐ KHÔNG ĐẠT |
| Ghi chú | |

### F. Kafka

Mọi ca Kafka chạy `kafka-load` (producer `acks=all`, idempotent) **trong lúc** gây lỗi. Sau khi load chạy xong (`docker logs -f ft-kload-ft_probe` thấy dòng tổng kết), chạy `kafka-check` để biết có mất bản ghi nào không.

#### FT-50 · Mất 1 broker (`kafka-2`, dừng lâu)

- **Kỳ vọng:**
  - Leader của các partition trên kafka-2 chuyển sang broker khác (scale 0 là controlled shutdown nên gần như tức thì). ISR còn 2, bằng min ISR, nên ghi tiếp tục.
  - **Không mất bản ghi đã xác nhận**, lỗi producer khoảng 0.
  - Bật lại: kafka-2 bắt kịp, under-replicated = 0. Leader không tự cân bằng lại ngay (`auto.leader.rebalance` khoảng 5 phút).

```bash
./ft.sh begin FT-50
./ft.sh kafka-load ft_probe 60000 100          # 10 phút
sleep 60
./ft.sh down kafka-2
sleep 60; ./ft.sh status kafka; ./ft.sh kafka-check ft_probe     # ISR 2, thiếu ISR
sleep 120
./ft.sh up kafka-2
#   chờ load xong
./ft.sh kafka-check ft_probe
./ft.sh status kafka                            # under-replicated = 0
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Đã xác nhận / có trong topic / **mất** | |
| Lỗi producer | |
| Độ trễ tối đa trong log perf-test (`max latency`) | |
| Under-replicated về 0 sau mốc `up` (s) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-51 · Crash broker đang là controller leader

- **Chuẩn bị:** `./ft.sh status kafka` để biết `LeaderId`.
- **Kỳ vọng:**
  - Quorum bầu controller mới trong 1–2 s.
  - Partition do broker đó làm leader không ghi được cho tới khi broker bị coi là chết (`broker.session.timeout.ms` mặc định 9 s). Producer thử lại, chậm tối đa khoảng 10–15 s, không mất bản ghi.
  - Swarm dựng lại broker sau khoảng 10 s.

```bash
./ft.sh begin FT-51
./ft.sh kafka-load ft_probe 30000 100
sleep 30
./ft.sh kill kafka-N                            # N = LeaderId
sleep 15; ./ft.sh status kafka                  # LeaderId mới
#   chờ load xong
./ft.sh kafka-check ft_probe
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| LeaderId cũ → mới | |
| Đã xác nhận / có trong topic / **mất** | |
| Lỗi producer, max latency | |
| Broker chạy lại sau (s) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-52 · Mất 2 broker (GIỚI HẠN)

- **Kỳ vọng:** mất quorum KRaft (còn 1/3) và ISR < 2, nên ghi bị từ chối hoặc timeout (producer báo lỗi sau `delivery.timeout.ms` 120 s). **Không mất ngầm**: số trong topic ≥ số đã xác nhận. Bật lại thì tự hồi phục.

```bash
./ft.sh begin FT-52
./ft.sh kafka-load ft_probe 30000 100
sleep 30
./ft.sh down kafka-2 kafka-3
sleep 150
./ft.sh status kafka                            # có thể treo tới timeout: mất quorum
./ft.sh up kafka-2 kafka-3
#   chờ load xong
./ft.sh kafka-check ft_probe
./ft.sh status kafka
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Lỗi producer (số, loại) | |
| Đã xác nhận / có trong topic / **mất** | |
| Ghi lại được sau mốc `up` (s) | |
| **Kết luận** | ☐ GIỚI HẠN (đúng dự báo) ☐ KHÔNG ĐẠT |
| Ghi chú | |

### G. Spark

Nhóm này cần P2. Job thử `spark/ft_stream.py` đọc topic `ft_stream` và ghi mỗi bản ghi thành một dòng `(partition, offset)` vào `ft_test.spark_sink`, checkpoint trên EFS. Job chạy giống các job của dự án: `spark-submit` **bên trong container spark-master** (client mode). Vì vậy `spark-submit` và `spark-stop` phải chạy trên manager đang giữ spark-master (`./ft.sh where spark-master`).

**Khởi động trước nhóm G:**

```bash
./ft.sh kafka-load ft_stream 180000 100        # 30 phút dữ liệu cho stream
./ft.sh spark-submit                           # trên manager đang giữ spark-master
sleep 90; ./ft.sh spark-log 20                 # thấy "[ft_stream] batch N ghi xong"
./ft.sh status spark                           # app ft_stream (3 core), 3 worker ALIVE
./ft.sh spark-gaps                             # nền: khoảng nghỉ giữa các batch ~5 s
```

Sau cả nhóm, khi `kafka-load` đã xong và job đã đọc hết: `./ft.sh ch-compare` cho số **thiếu** và **trùng** của stream.

#### FT-60 · Crash 1 worker giữa stream (`spark-worker-2`)

- **Kỳ vọng:**
  - Driver mất 1 executor và chạy lại task trên 2 executor còn lại. Stream không dừng: khoảng nghỉ ≤ vài chục giây.
  - Swarm dựng lại worker sau khoảng 10 s. Worker đăng ký lại với master và app nhận lại executor.
  - Không thiếu dữ liệu. Trùng 0 hoặc rất ít (ReplicatedMergeTree bỏ block INSERT giống hệt khi task chạy lại).

```bash
./ft.sh begin FT-60
./ft.sh kill spark-worker-2
sleep 90; ./ft.sh status spark                 # worker-2 ALIVE lại? app lại đủ 3 core?
./ft.sh spark-log 30
./ft.sh end
./ft.sh spark-gaps
```

| Chỉ số | Giá trị |
|---|---|
| Khoảng nghỉ dài nhất của stream quanh T0 (s) | |
| Worker ALIVE lại sau (s), app đủ core lại sau (s) | |
| Thiếu / trùng (`ch-compare` cuối nhóm) | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-61 · Crash `spark-master`

- **Kỳ vọng:**
  - Swarm dựng lại container sau khoảng 10 s. Master phục hồi từ EFS (`recoveryMode=FILESYSTEM`), 3 worker ALIVE lại trong khoảng 1 phút.
  - **Driver chết theo** vì chạy trong container, nên stream dừng cho tới khi submit lại.
  - Submit lại thì chạy tiếp từ checkpoint EFS: không thiếu, có thể trùng phần batch đang ghi dở.

```bash
./ft.sh begin FT-61
./ft.sh kill spark-master
sleep 60; ./ft.sh status spark
./ft.sh where spark-master                     # submit lại trên node này
./ft.sh spark-submit
sleep 120; ./ft.sh spark-log 20
./ft.sh end
./ft.sh spark-gaps
```

| Chỉ số | Giá trị |
|---|---|
| Master ALIVE lại sau (s), node | |
| 3 worker ALIVE lại sau (s) | |
| Khoảng nghỉ stream (kill → batch đầu sau submit lại) | |
| Thiếu / trùng | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ GIỚI HẠN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-61b · Tắt máy manager đang giữ `spark-master`

- **Kỳ vọng:** máy bị coi là `Down` sau khoảng 10–30 s. Task spark-master chạy trên manager khác (image đã kéo sẵn ở P3) và đọc lại trạng thái từ EFS. Phần còn lại giống FT-61.

```bash
./ft.sh where spark-master                     # node M; chạy ft.sh trên manager KHÁC M
./ft.sh begin FT-61b
./ft.sh mark "stop docker M"
#   trên M:  sudo systemctl stop docker.socket docker
watch -n 5 'docker service ps ecom_spark-master | head -3'    # task mới trên manager khác
./ft.sh status spark
#   ssh vào manager mới:  cd ~/swarm/fault_tolerance && ./ft.sh spark-submit
#   bật lại M:  sudo systemctl start docker
./ft.sh mark "start docker M"
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Node M → node mới | |
| M thành `Down` sau (s), spark-master Running trên node mới sau (s) | |
| 3 worker ALIVE lại sau (s) | |
| Khoảng nghỉ stream, thiếu / trùng | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ GIỚI HẠN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-62 · Mất `clickhouse-1` khi stream đang chạy (GIỚI HẠN)

- **Kỳ vọng:** JDBC ghi lỗi. Task thử lại 4 lần (`spark.task.maxFailures`) rồi query dừng và driver thoát. Bật ch1 lên và submit lại thì chạy tiếp từ checkpoint, không thiếu.

```bash
./ft.sh begin FT-62
./ft.sh down clickhouse-1
sleep 60; ./ft.sh spark-log 30                 # lỗi JDBC, query dừng
./ft.sh status spark                           # không còn app ft_stream
./ft.sh up clickhouse-1
sleep 150                                      # chờ clickhouse-1 healthy
./ft.sh spark-submit
sleep 120; ./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Job chết sau T0 bao lâu | |
| Khoảng nghỉ stream (tới batch đầu sau submit lại) | |
| Thiếu / trùng | |
| **Kết luận** | ☐ GIỚI HẠN (đúng dự báo) ☐ KHÔNG ĐẠT |
| Ghi chú | |

### H. Máy / AZ

#### FT-70 · Tắt máy `storage-3` (mất keeper-3, kafka-3, clickhouse-3 cùng lúc)

- **Chuẩn bị:** `./ft.sh status keeper kafka` để ghi xem storage-3 có đang giữ leader Keeper hoặc controller Kafka không.
- **Kỳ vọng:**
  - Mỗi cụm còn 2/3, nên đọc (haproxy tới ch2), ghi (ch1) và Kafka đều tiếp tục. Có thể có gián đoạn ngắn nếu storage-3 giữ leader.
  - Máy bật lại: task tự chạy, replica bắt kịp, under-replicated = 0, `ch-compare` KHỚP.

```bash
./ft.sh begin FT-70
./ft.sh kafka-load ft_probe 60000 100
./ft.sh mark "stop EC2 storage-3"
#   AWS console: Stop instance storage-3 (hoặc trên máy đó: sudo poweroff)
sleep 300; ./ft.sh status
#   AWS console: Start instance; chờ node Ready và 3 task của storage-3 Running
./ft.sh mark "start EC2 storage-3"
sleep 180; ./ft.sh status
./ft.sh kafka-check ft_probe; ./ft.sh ch-compare
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| storage-3 có giữ leader Keeper / controller Kafka? | |
| Gián đoạn read / write / web | |
| Kafka: **mất** / lỗi producer | |
| Node `Down` sau (s); 3 task Running lại sau khi bật máy (s) | |
| `ch-compare`, under-replicated sau cùng | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

#### FT-71 · Khởi động lại máy `storage-2` (dữ liệu có còn sau reboot)

- **Kỳ vọng:**
  - Dữ liệu trên `/data/ecom` còn nguyên: không mất dòng, không mất offset.
  - Task tự chạy lại nhờ docker `enabled` và `restart_policy`.
  - Trong lúc reboot, đọc qua haproxy dồn về ch3.

```bash
./ft.sh ch-compare; ./ft.sh kafka-check ft_probe   # số liệu TRƯỚC, chép vào bảng
./ft.sh begin FT-71
./ft.sh mark "reboot storage-2"
#   trên storage-2:  sudo reboot
#   chờ node Ready, đủ 19/19:  ./ft.sh status swarm  (lặp lại)
./ft.sh status
./ft.sh ch-compare; ./ft.sh kafka-check ft_probe   # số liệu SAU
./ft.sh end
```

| Chỉ số | Giá trị |
|---|---|
| Trước: dòng probe / offset ft_probe | |
| Sau: dòng probe / offset ft_probe | |
| Từ `reboot` tới 19/19 (s) | |
| Gián đoạn read / write / web | |
| **Kết luận** | ☐ ĐẠT ☐ ĐẠT MỘT PHẦN ☐ KHÔNG ĐẠT |
| Ghi chú | |

---

## 6. Kiểm tra cuối và dọn dẹp

```bash
./ft.sh status                  # 19/19, under-replicated 0, READONLY 0, QUEUE 0
./ft.sh kafka-check ft_probe
./ft.sh ch-compare              # 3 replica KHỚP; không mất dòng đã OK
./ft.sh outage read; ./ft.sh outage write     # toàn lượt
./ft.sh collect                 # results/<lượt>.tar.gz -> chép về máy, đưa vào evidence/<tuần>/
./ft.sh cleanup                 # gõ yes: xoá ft_test (3 replica), 2 topic, _ft trên EFS
```

Trên laptop: Ctrl+C cửa sổ `web`, chạy `./ft.sh outage web` (toàn lượt), rồi chép `results/<lượt>/web_*.log` vào cùng chỗ.

Nếu đã sửa `env/resources.env` ở P2 và muốn trả về như cũ: sửa lại rồi `bash ../scripts/deploy.sh`.

| Kiểm tra cuối | Kết quả |
|---|---|
| 19/19 service | ☐ |
| Kafka under-replicated = 0 | ☐ |
| ClickHouse READONLY = 0, QUEUE = 0 | ☐ |
| `ch-compare`: 3 replica KHỚP, không mất | ☐ |
| Đã `collect` và chép kết quả về | ☐ |
| Đã `cleanup` | ☐ |

---

## 7. Tổng hợp kết quả (điền)

| Ca | Thành phần / lỗi | Gián đoạn (read / write / web) | Mất / trùng | Kết luận |
|---|---|---|---|---|
| FT-00 | Đường nền | | | |
| FT-01 | Crash nginx-2 | | | |
| FT-02 | Mất manager Leader | | | |
| FT-10 | Mất haproxy-1 | | | |
| FT-11 | Mất haproxy-2 | | | |
| FT-20 | Mất dashboard | | | |
| FT-21 | Mất nginx-1 | | | |
| FT-30 | Mất clickhouse-2 | | | |
| FT-31 | Replica bắt kịp + DDL | | | |
| FT-32 | Mất clickhouse-1 | | | |
| FT-33 | Mất clickhouse-2 + 3 | | | |
| FT-40 | Mất keeper leader | | | |
| FT-41 | Mất 2 keeper | | | |
| FT-50 | Mất 1 broker | | | |
| FT-51 | Crash controller leader | | | |
| FT-52 | Mất 2 broker | | | |
| FT-60 | Crash spark-worker | | | |
| FT-61 | Crash spark-master | | | |
| FT-61b | Tắt manager giữ spark-master | | | |
| FT-62 | Mất clickhouse-1 khi stream | | | |
| FT-70 | Tắt máy storage-3 | | | |
| FT-71 | Reboot storage-2 | | | |

**Điểm chết đơn (SPOF) thực tế và đề xuất** (điền; vài gợi ý theo thiết kế hiện tại):

| Phát hiện | Ảnh hưởng | Đề xuất |
|---|---|---|
| Ghi chỉ qua `clickhouse-1` | Mất ch1 thì Spark/ETL dừng | JDBC nhiều host có failover (`jdbc:clickhouse://clickhouse-1:8123,clickhouse-2:8123,...`), hoặc thêm một backend ghi trong haproxy |
| Đọc chỉ qua ch2/ch3 | Mất ch2 và ch3 thì dashboard chết dù ch1 sống | Thêm `server ch1 … backup` vào `haproxy.cfg` |
| Driver trong container spark-master | Master chết thì job chết | Chạy driver ở container hoặc service riêng, hoặc `--deploy-mode cluster --supervise` |
| 2 IP nginx riêng | Mất một nginx thì client ở IP đó mất truy cập | LB hoặc Cloudflare có health-check trước 2 nginx |
| Alias `haproxy` dùng chung (FT-10/11) | | |
| | | |

---

## Phụ lục

### A. Tra cứu nhanh

```bash
docker stack ps ecom --no-trunc | grep -v Running     # task lỗi và lý do (cột ERROR)
docker service ps ecom_<svc> --no-trunc               # lịch sử task của 1 service
docker service logs --since 10m ecom_<svc> 2>&1 | tail -50
docker service logs --since 30m ecom_haproxy-1 2>&1 | grep 'clickhouse_read/'   # haproxy loại / nhận lại backend
docker logs -f ft-kload-ft_probe                       # tiến độ kafka-load (mỗi 5 s 1 dòng)
./ft.sh probes logs write 30                           # 30 dòng cuối của probe ghi
```

Đọc kết quả `outage`:

```
== Gián đoạn: read   [10:02:00 -> 10:06:00]
  #1  10:02:12 -> 10:02:20  = 8 s  (8 lần FAIL)  | sau mốc "FT-30 down clickhouse-2" 2 s
       lỗi đầu : http=000 curl=7 via=10.0.3.5        <- curl=7: không kết nối được; via = VIP đã dùng
       OK trước: clickhouse-2 via=10.0.3.5 t=0.01s
       OK sau  : clickhouse-3 via=10.0.3.5 t=0.01s   <- haproxy đã chuyển sang clickhouse-3
  Tổng: 1 khoảng, 8 s gián đoạn.  OK 231, FAIL 8  | trả lời bởi: clickhouse-2=12, clickhouse-3=227
```

- "sau mốc … N s" là thời gian từ lúc gây lỗi tới khi người dùng bắt đầu thấy lỗi.
- Mã `http`: `000` là không kết nối được (nginx hoặc haproxy chết, hoặc DNS lỗi), `502/503/504` là proxy sống nhưng phía sau chết.
- Với `write`, chi tiết FAIL là thông điệp của ClickHouse (`readonly`, `Connection refused`, `Coordination`…).

Đọc kết quả `ch-compare`: **Thừa** là INSERT báo lỗi (timeout) nhưng thực ra đã ghi. Không phải mất dữ liệu, nhưng nên ghi lại vì Spark retry sẽ gặp đúng tình huống này.

### B. Sự cố của chính bộ thử

| Triệu chứng | Xử lý |
|---|---|
| `Lệnh này phải chạy trên một manager` | SSH vào manager. Riêng `web` và `outage web` chạy trên laptop |
| `kill` báo không kill được | Node chưa có `docker:cli` (chạy `prepull`), hoặc task đang khởi động lại. Làm tay theo lệnh in ra rồi `./ft.sh mark "kill <svc>"` |
| `status kafka` treo khoảng 2 phút | Bình thường khi mất quorum (FT-52). Lệnh có timeout 120 s |
| `spark-submit`: spark-master không chạy trên máy này | `./ft.sh where spark-master`, SSH vào node đó (cần thư mục `~/swarm`), hoặc chạy thẳng lệnh `docker exec -d …` được in ra |
| `setup`: không thấy EFS | Máy này chưa mount EFS. Chạy `setup` trên manager đã mount (mọi manager đều nên có, theo `scripts/05_mount_efs.sh`) |
| Probe read FAIL `http=401/516` | Sai user hoặc mật khẩu trong `../secrets/`: phải đúng file đã dùng khi deploy |
| Muốn làm lại từ đầu | `./ft.sh cleanup`, rồi `./ft.sh setup`. Lượt mới có mã mới |
