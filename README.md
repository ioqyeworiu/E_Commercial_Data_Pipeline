# E-Commercial Data Pipeline

Pipeline dữ liệu thương mại điện tử: cào trang sản phẩm và đánh giá trên Tiki.vn, đưa qua Kafka, xử lý bằng Spark và SQL, lưu trong ClickHouse theo các tầng **raw → bronze → silver → gold → mart**, rồi hiển thị trên dashboard Streamlit.

Trang này là bản đồ để đọc repo, tập trung vào hai phần **ETL** và **deploy**. Chi tiết từng phần nằm ở các tài liệu được link bên dưới.

## Cấu trúc dự án

```
.
├─ src/
│  ├─ python/
│  │  ├─ crawler/          crawler: lấy URL đến hạn từ Postgres, cào Tiki, gửi JSON vào Kafka
│  │  ├─ ETL/          ★   các tầng ETL, đặt tên theo thứ tự chạy (a_raw … f_late_data)
│  │  ├─ dashboard/        dashboard thị trường (Streamlit, 43 truy vấn)
│  │  └─ tech_dashboard/   dashboard kỹ thuật (CPU, RAM, ổ đĩa, container)
│  └─ sql_script/
│     ├─ clickhouse/       DDL các tầng, kiểm tra chất lượng dữ liệu, truy vấn dashboard
│     └─ postgresql/       bảng crawl_state (hàng đợi URL cần cào)
├─ deploy/swarm/       ★   triển khai cụm Docker Swarm trên AWS
├─ docs/                   tài liệu deploy, dung lượng đĩa, hình sơ đồ
├─ docker-compose.yml      môi trường dev 1 máy
└─ dockerfile.spark        image Spark dùng chung
```

## ETL

```mermaid
flowchart LR
    PG[(Postgres<br/>crawl_state)] --> CR[Crawler]
    CR --> K[[Kafka<br/>product_data_changes<br/>user_review]]
    K -->|Spark Streaming| RAW[("raw_*")]
    RAW -->|Spark batch<br/>hoặc SQL theo ngày| BR[("bronze_*")]
    BR -->|SQL| SV[("silver_*")]
    SV -->|SQL 01–11| GD[("gold_*<br/>star schema")]
    GD -->|SQL 01–08| MT[("mart_*")]
    MT --> DB[Dashboard]
    RAW -.->|dữ liệu đến trễ| LATE[f_late_data]
    LATE -.-> BR
    DQ{{Kiểm tra<br/>chất lượng dữ liệu}} -.-> RAW & BR & SV & GD
```

| Tầng | Thư mục `src/python/ETL/` | Công cụ | Việc chính | Tài liệu |
|---|---|---|---|---|
| Raw | `a_raw/` | Spark Structured Streaming | Đọc Kafka, giữ nguyên dạng chuỗi, chống trùng bằng `idempotency_key` | |
| Bronze | `b_bronze/` | Spark batch hoặc SQL theo ngày | Ép kiểu, chuẩn hoá giá, giảm giá, lượt bán, thương hiệu | [BRONZE_SQL_PERFORMANCE](src/python/ETL/b_bronze/BRONZE_SQL_PERFORMANCE.md) |
| Silver | `c_silver/` | SQL ClickHouse | Bảng chiều sản phẩm, thương hiệu, người bán, danh mục; gom tên trùng bằng MinHash LSH | [NAME_ALIAS_REPORT](src/python/ETL/c_silver/entity_resolution/NAME_ALIAS_REPORT.md) |
| Gold | `d_gold/` | SQL (file 01–11) | Star schema: 6 bảng chiều, fact snapshot, fact theo ngày, đổi giá, review | [GOLD_LAYER](src/python/ETL/d_gold/GOLD_LAYER.md) |
| Mart | `e_mart/` | SQL (file 01–08) | Bảng tổng hợp cho dashboard, nạp lại trọn vẹn bằng `REPLACE PARTITION` | [MART_LAYER](src/python/ETL/e_mart/MART_LAYER.md) |
| Late data | `f_late_data/` | SQL + `run_late_data.sh` | Đưa các dòng đến trễ từ raw vào bronze | [LATE_DATA](src/python/ETL/f_late_data/LATE_DATA.md) |

DDL của từng tầng nằm ở `src/sql_script/clickhouse/ddl/`. Bộ kiểm tra chất lượng dữ liệu (khoảng 276 check cho mọi tầng) nằm ở [`src/sql_script/clickhouse/data_quality/`](src/sql_script/clickhouse/data_quality/README.md).

## Deploy

Dự án có hai môi trường:

- **Dev (1 máy):** `docker-compose.yml` chạy Postgres, 1 broker Kafka, Spark (master, 2 worker, Spark Connect), ClickHouse và dashboard. Mỗi container 1 CPU / 1 GB, riêng ClickHouse 2 CPU / 3 GB.
- **Cụm AWS:** `deploy/swarm/` triển khai 19 service lên Docker Swarm gồm 15 máy EC2 Graviton (arm64).

| Nhóm máy (nhãn `role`) | Số máy | Service | CPU / RAM limit | EC2 tối thiểu | Vai trò |
|---|---|---|---|---|---|
| `manager-1..3` | 3 | spark-master (1 bản) | 1 / 2G | 2 vCPU / 4 GiB | Quản lý Swarm, điều phối Spark |
| `spark-wk-1..3` | 3 | spark-worker | 2 / 3G | 2 vCPU / 4 GiB | Chạy executor Spark |
| `storage-1..3` | 3 | keeper + kafka + clickhouse | 1/2G + 1/6G + 2/6G | 4 vCPU / 16 GiB | Lưu trữ, nhân bản 3 bản |
| `haproxy-1..2` | 2 | haproxy | 2 / 512M | 2 vCPU / ≥1 GiB | Cân bằng tải đọc ClickHouse |
| `dashboard-1..2` | 2 | dashboard Streamlit | 2 / 512M | 2 vCPU / ≥1 GiB | Dashboard thị trường |
| `nginx-1..2` | 2 | nginx | 2 / 512M | 2 vCPU / ≥1 GiB | Cổng duy nhất ra ngoài (:80) |

Số liệu là cấu hình thiết kế; giá trị thật đổi ở `deploy/swarm/env/resources.env`.

**Luồng:** người dùng → nginx → dashboard → haproxy → clickhouse-2/3. Spark đọc Kafka (3 broker, nhân bản 3) và ghi vào clickhouse-1; 3 Keeper điều phối nhân bản giữa 3 ClickHouse. Checkpoint Spark nằm trên EFS.

**Các bước:** chuẩn bị từng máy (`scripts/00`, `05`, `07`), kiểm tra nhãn (`01`), build image (`04`, `06`), chạy `deploy.sh`, rồi tạo topic Kafka và database ClickHouse (`02`, `03`). Hướng dẫn từng lệnh ở [deploy_manual.md](docs/swarm/deploy_manual.md), thiết kế ở [SWARM_DEPLOY.md](docs/swarm/SWARM_DEPLOY.md), thử chịu lỗi ở [fault_tolerance](deploy/swarm/fault_tolerance/README.md).

> [!IMPORTANT]
> Mã job Spark đang trỏ `kafka-1:9092` và `clickhouse-server:8123` (môi trường dev). Trên cụm phải đổi thành `kafka-1:9093,kafka-2:9093,kafka-3:9093` và `clickhouse-1:8123`.

## Đọc tiếp

- [Dashboard thị trường](src/python/dashboard/README.md) và [danh mục biểu đồ](src/sql_script/clickhouse/query_dashboard/README.md)
- [Danh sách check chất lượng dữ liệu](src/sql_script/clickhouse/data_quality/README.md)
- [Dung lượng đĩa Docker](docs/DISK_USAGE_REPORT.md)
- [CLAUDE.md](CLAUDE.md): ghi chú kỹ thuật đầy đủ
