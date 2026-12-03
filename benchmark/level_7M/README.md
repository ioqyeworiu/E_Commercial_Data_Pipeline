# Mức 7M: 7.000.000 snapshot sản phẩm + 427.625 review

> Sinh tự động bởi `scripts/py/render_report.py` từ `level_7M/metrics/` (lượt `r1`). Số liệu không sửa tay; nhận xét viết ở cuối file.

Cắt từ topic benchmark tới `observed_at` ≤ **2026-11-02 13:21:35**. Offset kết thúc theo partition: sản phẩm `{'0': 2348020, '1': 2342508, '2': 2309472}`, review `{'0': 139994, '1': 140836, '2': 146795}`.

## 1. Tổng quan các stage

Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).

| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |
|---|---:|---:|---:|---:|
| Tạo DB + bảng | 22,4 | – | – | 0 |
| S1 Kafka → raw (Spark Structured Streaming) | 1.246,4 | 7.427.625 | 5.959 | 0 |
| S2a raw → bronze (Spark) | 1.668,0 | 7.372.325 | 4.420 | 0 |
| S2b raw → bronze (SQL, 3 lần) | 254,3 | 7.372.325 | 94.983 | 0 |
| S3 silver | 69,5 | 6.964.901 | 100.243 | 0 |
| S4 gold | 138,9 | 6.964.901 | 50.143 | 0 |
| S5 mart | 85,3 | 6.964.901 | 81.661 | 0 |
| S6 truy vấn dashboard | 22,2 | – | – | 0 |

![Thời gian từng stage](charts/stages.png)

## 2. S1 Kafka → raw: throughput, consumer lag, processing latency

| | Sản phẩm | Review |
|---|---:|---:|
| Thời gian job (s) | 1.082,4 | 111,6 |
| Throughput (message của mức / s) | 6.467 | 3.833 |
| Số batch có dữ liệu | 71 | 9 |
| Lag lúc bắt đầu (message) | 7.000.000 | 427.625 |
| Batch p50 (s) | 14,35 | 4,67 |
| Batch p95 (s) | 20,07 | 24,81 |
| Batch p99 (s) | 28,93 | 33,65 |
| Tỉ trọng addBatch | 0,959 | 0,889 |
| State dedup cuối (dòng) | 6.964.901 | 407.424 |
| State dedup cuối (MiB RAM) | 45,3 | 32,7 |

- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).
- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup theo state RocksDB và ghi JDBC vào ClickHouse.

![Lag](charts/raw_lag.png)

![Latency batch](charts/raw_batch_latency.png)

![Throughput](charts/raw_throughput.png)

Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):

```
raw_user_review	407424	407424
raw_product_snapshot	6964901	6964901
```

## 3. S2 raw → bronze: Spark và SQL

| | Spark (s) | SQL median (s) | SQL nhanh hơn |
|---|---:|---:|---:|
| Sản phẩm | 1.530,7 | 73,23 | 20,9× |
| Review | 106,2 | 4,38 | 24,2× |

Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): **PARITY OK**.

![Spark vs SQL](charts/bronze_spark_vs_sql.png)

## 4. S2b–S5 (SQL trong ClickHouse): từng file

Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy 3 lần); "truy vấn phụ" = TRUNCATE, đếm dòng, fingerprint parity.

| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| bronze_sql | `load_bronze_product_snapshot.sql` | 72,55 | 20.894.703 | 6.964.901 | 898 | 91,7 | 60 |
| bronze_sql | `load_bronze_review_snapshot.sql` | 3,86 | 407.424 | 407.424 | 260 | 3,6 | 0 |
| bronze_sql | truy vấn phụ | 18,72 | 7.372.325 | 0 | 53 | 12,0 | 0 |
| silver | `load_silver_category.sql` | 7,57 | 9.933.537 | 101 | 1.419 | 10,9 | 440 |
| silver | `load_silver_brand.sql` | 4,17 | 6.964.901 | 1.770 | 1.014 | 7,2 | 0 |
| silver | `load_silver_seller.sql` | 4,12 | 6.964.901 | 129.152 | 771 | 7,2 | 0 |
| silver | `load_silver_product.sql` | 16,06 | 13.929.802 | 147.674 | 1.419 | 28,5 | 3.452 |
| silver | `load_silver_product_snapshot.sql` | 26,12 | 6.964.901 | 6.964.901 | 694 | 22,8 | 0 |
| silver | `load_silver_name_alias.sql` | 7,42 | 14.246.798 | 20.682 | 430 | 7,5 | 0 |
| gold | `01_load_gold_dim_date.sql` | 0,06 | 5.844 | 5.844 | 4 | 0,0 | 0 |
| gold | `02_load_gold_dim_category.sql` | 0,06 | 101 | 101 | 3 | 0,0 | 0 |
| gold | `03_load_gold_dim_brand.sql` | 0,09 | 1.771 | 1.126 | 18 | 0,0 | 0 |
| gold | `04_load_gold_dim_seller.sql` | 0,07 | 129.153 | 5.742 | 5 | 0,0 | 0 |
| gold | `05_load_gold_dim_product.sql` | 3,29 | 7.112.575 | 147.674 | 410 | 2,7 | 0 |
| gold | `06_load_gold_dim_reviewer.sql` | 0,41 | 407.424 | 142.669 | 79 | 0,4 | 0 |
| gold | `07_load_gold_fact_product_snapshot.sql` | 27,76 | 7.095.823 | 6.964.901 | 1.542 | 25,4 | 0 |
| gold | `08_load_gold_fact_product_daily.sql` | 75,93 | 19.668.663 | 5.738.861 | 2.149 | 107,3 | 5.627 |
| gold | `09_load_gold_fact_price_change.sql` | 10,54 | 13.929.802 | 435.992 | 1.379 | 16,0 | 1.605 |
| gold | `10_load_gold_fact_review.sql` | 6,08 | 7.372.325 | 407.377 | 698 | 6,2 | 114 |
| gold | `11_load_gold_fact_seller_daily.sql` | 6,49 | 12.703.762 | 341.299 | 313 | 8,7 | 129 |
| mart | `01_load_mart_kpi_daily.sql` | 2,17 | 6.180.697 | 63 | 95 | 2,4 | 0 |
| mart | `02_load_mart_category_daily.sql` | 2,57 | 6.175.017 | 6.363 | 156 | 3,3 | 0 |
| mart | `03_load_mart_brand_daily.sql` | 5,28 | 6.176.244 | 84.558 | 287 | 6,1 | 68 |
| mart | `04_load_mart_seller_daily.sql` | 8,23 | 12.260.919 | 341.094 | 304 | 10,3 | 134 |
| mart | `05_load_mart_price_discount_daily.sql` | 2,02 | 5.739.025 | 35.124 | 41 | 2,8 | 0 |
| mart | `06_load_mart_product_scorecard.sql` | 7,86 | 6.736.936 | 143.765 | 515 | 7,6 | 148 |
| mart | `07_load_mart_sale_event_product.sql` | 52,73 | 12.728.265 | 181.527 | 1.239 | 85,1 | 2.441 |
| mart | `08_load_mart_review_monthly.sql` | 0,78 | 550.147 | 7.868 | 79 | 0,4 | 0 |

Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).

![Loader](charts/loaders.png)

## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)

| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |
|---|---|---:|---:|---:|---:|
| setup | clickhouse_server | 29 | 60 | 454 | 4.919 |
| setup | kafka_1 | 13 | 40 | 471 | 4.919 |
| setup | spark_master | 0 | 0 | 340 | 4.919 |
| setup | spark_worker_1 | 0 | 0 | 180 | 4.919 |
| setup | spark_worker_2 | 0 | 0 | 172 | 4.919 |
| raw | clickhouse_server | 24 | 75 | 974 | 3.468 |
| raw | kafka_1 | 23 | 97 | 565 | 3.468 |
| raw | spark_master | 11 | 85 | 937 | 3.468 |
| raw | spark_worker_1 | 52 | 95 | 1.020 | 3.468 |
| raw | spark_worker_2 | 60 | 97 | 1.016 | 3.468 |
| bronze_spark | clickhouse_server | 36 | 83 | 1.332 | 3.507 |
| bronze_spark | kafka_1 | 19 | 95 | 566 | 3.507 |
| bronze_spark | spark_master | 4 | 4 | 858 | 3.507 |
| bronze_spark | spark_worker_1 | 63 | 75 | 600 | 3.507 |
| bronze_spark | spark_worker_2 | 4 | 25 | 684 | 3.507 |
| bronze_sql | clickhouse_server | 138 | 190 | 1.181 | 3.891 |
| bronze_sql | kafka_1 | 19 | 95 | 555 | 3.891 |
| bronze_sql | spark_master | 0 | 0 | 331 | 3.891 |
| bronze_sql | spark_worker_1 | 0 | 0 | 181 | 3.891 |
| bronze_sql | spark_worker_2 | 0 | 0 | 165 | 3.891 |
| silver | clickhouse_server | 134 | 182 | 1.853 | 4.182 |
| silver | kafka_1 | 20 | 93 | 540 | 4.182 |
| silver | spark_master | 0 | 0 | 331 | 4.182 |
| silver | spark_worker_1 | 0 | 1 | 181 | 4.182 |
| silver | spark_worker_2 | 0 | 0 | 165 | 4.182 |
| gold | clickhouse_server | 136 | 186 | 1.967 | 4.229 |
| gold | kafka_1 | 15 | 91 | 562 | 4.229 |
| gold | spark_master | 0 | 0 | 331 | 4.229 |
| gold | spark_worker_1 | 0 | 0 | 181 | 4.229 |
| gold | spark_worker_2 | 0 | 0 | 165 | 4.229 |
| mart | clickhouse_server | 133 | 187 | 1.038 | 4.515 |
| mart | kafka_1 | 13 | 93 | 566 | 4.515 |
| mart | spark_master | 0 | 1 | 331 | 4.515 |
| mart | spark_worker_1 | 0 | 0 | 181 | 4.515 |
| mart | spark_worker_2 | 0 | 0 | 165 | 4.515 |
| serve | clickhouse_server | 22 | 46 | 451 | 4.486 |
| serve | kafka_1 | 3 | 6 | 478 | 4.486 |
| serve | spark_master | 1 | 2 | 331 | 4.486 |
| serve | spark_worker_1 | 0 | 0 | 181 | 4.486 |
| serve | spark_worker_2 | 0 | 0 | 165 | 4.486 |

![Tài nguyên](charts/resources.png)

## 6. Truy vấn dashboard

43 truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). p50 **49 ms**, p95 **168 ms**, chậm nhất 307 ms, lỗi 0.

![Latency dashboard](charts/serve_latency.png)

## Nhận xét

<!-- nhận xét:start -->
- Mức này cắt lúc 2/11, không thêm ngày sale nào so với 5M. Vì vậy `07_load_mart_sale_event_product` chỉ tăng nhẹ, từ 44 lên 53 s.
- gold `08_load_gold_fact_product_daily`: RAM đỉnh 2,15 GB, spill 5,6 GB. RAM đỉnh tiếp tục tăng gần tuyến tính theo dữ liệu.
- Mọi kiểm tra đều đạt: PARITY OK, raw bằng số khóa, 0 truy vấn lỗi.
<!-- nhận xét:end -->

<!-- opt:start -->
## 7. Thử tối ưu loader Spark (lượt o1, 2026-12-02)

_Sinh tự động bởi `scripts/py/render_report.py --opt 7M` từ `opt/summary.json` (chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._

Năm cách thử, theo phân tích nguyên nhân chậm ở README tổng (mục 5.2 và 5.3):

| # | Tầng | Thay đổi so với r1 |
|---|---|---|
| 1 | bronze | JDBC `batchsize` 20.000 dòng / INSERT (r1 không đặt → 1.000) |
| 2 | bronze | đọc JDBC thành 2 partition: `predicates` `cityHash64(url_id) % 2 = 0 / 1` (r1: 1 partition = 1 task) |
| 3 | raw | `maxOffsetsPerTrigger` 300k sản phẩm / 150k review (r1: 100k / 50k) |
| 4 | raw | RocksDB changelog checkpointing: mỗi batch chỉ ghi file changelog, snapshot tải lên nền (r1: mỗi batch đồng bộ toàn bộ file SST lên checkpoint trên bind mount) |
| 5 | raw | bỏ `dropDuplicates` (không shuffle, không state store), bronze vẫn loại trùng theo `idempotency_key`; kèm `minPartitions` 6 để 3 partition Kafka chia đều cho 2 core |

Giới hạn gặp khi đo: driver ClickHouse JDBC 0.8.3 dựng cả batch INSERT thành **một chuỗi SQL** trong heap executor (`PreparedStatementImpl.executeBatch` → `StringBuilder`). Với executor 500m, INSERT 50.000 dòng (~1,2 KB / dòng) bị `OutOfMemoryError` (lượt R3 đầu tiên, 02/12). Vì vậy bronze dùng 20.000, còn các biến thể raw giữ mỗi INSERT ≤ 25.000 dòng như r1 (r1: 100k / 4 task = 25k).

Cấu hình đo ở mọi mức: **RA** = cách 3 + 4 (raw vẫn loại trùng như r1), **RB** = cách 3 + 5 (raw giữ bản lặp), **B12** = cách 1 + 2 (đọc raw của RA, giống đầu vào bronze của r1).

### 7.1 Kết quả

| Bước | Dữ liệu | Cấu hình | Giây | Nhanh hơn r1 | Dòng / s | Kiểm tra |
|---|---|---|---:|---:|---:|---|
| Kafka → raw | sản phẩm | r1 (gốc): 100k/batch, dedup RocksDB | 1.082,4 | – | 6.467 | r1 |
| Kafka → raw | sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 1.027,8 | **×1,05** | 6.810 | OK* (+25.000 dòng lặp: 1 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 701,2 | **×1,54** | 9.982 | OK* (+125.000 dòng lặp: 6 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | review | r1 (gốc): 50k/batch, dedup RocksDB | 111,6 | – | 3.832 | r1 |
| Kafka → raw | review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 76,0 | **×1,47** | 5.627 | OK |
| Kafka → raw | review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 71,4 | **×1,56** | 5.989 | OK |
| raw → bronze Spark | sản phẩm | r1 (gốc): batchsize 1000, 1 partition đọc | 1.530,7 | – | 4.550 | r1 |
| raw → bronze Spark | sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 833,3 | **×1,84** | 8.358 | OK |
| raw → bronze Spark | review | r1 (gốc): batchsize 1000, 1 partition đọc | 106,2 | – | 3.838 | r1 |
| raw → bronze Spark | review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 89,0 | **×1,19** | 4.578 | OK |

![r1 so với tối ưu](charts/opt_speedup.png)

### 7.2 Thời gian đi đâu: Kafka → raw

Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. *Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.

| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge | RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sản phẩm | r1 | 71 | 14,4 / 19,8 | 284 / 165,7 | 284 / 52 | 286,1 / 242,9 / 0,0 | 1.817 / 813 / 183 / 160 | 4.657 |
| sản phẩm | RA | 24 | 40,8 / 56,8 | 288 / 202,4 | 298 / 54 | 23,2 / 17,4 / 17,3 | 1.773 / 881 / 179 / 171 | 853 |
| sản phẩm | RB | 24 | 27,5 / 36,8 | 379 / 203,4 | 379 / 65 | 0,0 / 0,0 / 0,0 | 1.251 / 654 / 186 / 0 | 0 |
| review | r1 | 9 | 4,7 / 35,9 | 36 / 3,5 | 36 / 6 | 19,4 / 13,7 / 0,0 | 94 / 40 / 4 / 7 | 70 |
| review | RA | 3 | 13,9 / 49,3 | 24 / 6,5 | 29 / 3 | 3,6 / 2,4 / 2,4 | 90 / 41 / 4 / 7 | 25 |
| review | RB | 3 | 13,0 / 43,6 | 23 / 7,4 | 23 / 4 | 0,0 / 0,0 / 0,0 | 76 / 35 / 5 / 0 | 0 |

### 7.3 Thời gian đi đâu: raw → bronze Spark

| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) | Task: số / chạy / CPU / GC (s) |
|---|---|---:|---:|---:|---:|
| sản phẩm | r1 | 6.965 / 429,4 | 1.000 | 6.965 / 1.424 / 720,9 | 1 / 1.491 / 952 / 78 |
| sản phẩm | B12 | 349 / 172,5 | 19.957 | 349 / 66 / 185,3 | 2 / 1.564 / 1.179 / 138 |
| review | r1 | 408 / 34,6 | 999 | 408 / 76 / 34,2 | 3 / 97 / 38 / 2 |
| review | B12 | 22 / 3,5 | 18.519 | 22 / 3 / 3,3 | 4 / 98 / 47 / 3 |

### 7.5 Kiểm tra đúng đắn và tài nguyên

- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức (gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.
- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.
- Kết quả: mọi biến thể đạt. Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập `idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt này gồm cả phần chạy lại:
  - Kafka → raw sản phẩm RA: 1 INSERT lỗi, 1 lần task hỏng (~8,0 s task bị phí)
  - Kafka → raw sản phẩm RB: 6 INSERT lỗi, 6 lần task hỏng (~45,2 s task bị phí)
- RAM trống của Windows thấp nhất 508 MB ; RAM đỉnh của một Spark worker 1.024 MB (giới hạn 1.024 MB).

#### Nhận xét

<!-- tối ưu:start -->
- **B12 ×1,84 (bronze sản phẩm)**, cao nhất trong các mức, và không có INSERT nào lỗi. INSERT 6.965 → 349, merge 1.424 → 66 (721 → 185 s). Bronze trùng r1 từng dòng.
- **RB ×1,54 (raw sản phẩm), ×1,56 (review).** Có 6 INSERT lỗi tạm thời (125.000 dòng lặp, khoảng 45 s task bị phí), nên số sạch còn tốt hơn một chút.
- **RA ×1,05 (sản phẩm), ×1,47 (review).**
  - Changelog cắt commit RocksDB 286 → 23 s (đồng bộ file 243 → 17 s) và checkpoint 4,66 GB → 853 MB.
  - Tổng thời gian task chỉ giảm 1.817 → 1.773 s, vì CPU (+8 %), INSERT phía ClickHouse (+22 %) và merge (+17 %) đều đắt hơn ngày đo r1.
  - RAM worker lại chạm 1.024 MB.
- **Từ 3M đến 7M, thứ tự giữ nguyên: B12 ≈ ×1,8 > RB ≈ ×1,5–1,6 > RA ≈ ×1,0–1,2.** Lợi ích của changelog đo được rõ ở thời gian commit, nhưng bị độ lệch giữa hai ngày đo che mất. Mức 10M có thêm lượt chạy lại r1 cùng ngày (R0) để tách hai thứ này.
<!-- tối ưu:end -->

<!-- opt:end -->
