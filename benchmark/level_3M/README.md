# Mức 3M: 3.000.000 snapshot sản phẩm + 180.290 review

> Sinh tự động bởi `scripts/py/render_report.py` từ `level_3M/metrics/` (lượt `r1`). Số liệu không sửa tay; nhận xét viết ở cuối file.

Cắt từ topic benchmark tới `observed_at` ≤ **2026-09-27 17:17:17**. Offset kết thúc theo partition: sản phẩm `{'0': 1006715, '1': 1003958, '2': 989327}`, review `{'0': 58218, '1': 59424, '2': 62648}`.

## 1. Tổng quan các stage

Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).

| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |
|---|---:|---:|---:|---:|
| Tạo DB + bảng | 30,0 | – | – | 0 |
| S1 Kafka → raw (Spark Structured Streaming) | 619,7 | 3.180.290 | 5.132 | 0 |
| S2a raw → bronze (Spark) | 793,2 | 3.161.734 | 3.986 | 0 |
| S2b raw → bronze (SQL, 3 lần) | 118,7 | 3.161.734 | 96.728 | 0 |
| S3 silver | 30,7 | 2.984.885 | 97.323 | 0 |
| S4 gold | 59,3 | 2.984.885 | 50.361 | 0 |
| S5 mart | 30,0 | 2.984.885 | 99.563 | 0 |
| S6 truy vấn dashboard | 23,3 | – | – | 0 |

![Thời gian từng stage](charts/stages.png)

## 2. S1 Kafka → raw: throughput, consumer lag, processing latency

| | Sản phẩm | Review |
|---|---:|---:|
| Thời gian job (s) | 511,0 | 57,8 |
| Throughput (message của mức / s) | 5.870 | 3.119 |
| Số batch có dữ liệu | 31 | 4 |
| Lag lúc bắt đầu (message) | 3.000.000 | 180.290 |
| Batch p50 (s) | 15,22 | 6,92 |
| Batch p95 (s) | 23,04 | 29,70 |
| Batch p99 (s) | 39,73 | 32,66 |
| Tỉ trọng addBatch | 0,947 | 0,865 |
| State dedup cuối (dòng) | 2.984.885 | 176.849 |
| State dedup cuối (MiB RAM) | 37,6 | 9,6 |

- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).
- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup theo state RocksDB và ghi JDBC vào ClickHouse.

![Lag](charts/raw_lag.png)

![Latency batch](charts/raw_batch_latency.png)

![Throughput](charts/raw_throughput.png)

Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):

```
raw_user_review	176849	176849
raw_product_snapshot	2984885	2984885
```

## 3. S2 raw → bronze: Spark và SQL

| | Spark (s) | SQL median (s) | SQL nhanh hơn |
|---|---:|---:|---:|
| Sản phẩm | 686,0 | 30,87 | 22,2× |
| Review | 83,3 | 1,81 | 45,9× |

Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): **PARITY OK**.

![Spark vs SQL](charts/bronze_spark_vs_sql.png)

## 4. S2b–S5 (SQL trong ClickHouse): từng file

Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy 3 lần); "truy vấn phụ" = TRUNCATE, đếm dòng, fingerprint parity.

| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| bronze_sql | `load_bronze_product_snapshot.sql` | 31,59 | 8.954.655 | 2.984.885 | 863 | 40,9 | 0 |
| bronze_sql | `load_bronze_review_snapshot.sql` | 1,50 | 176.849 | 176.849 | 144 | 1,3 | 0 |
| bronze_sql | truy vấn phụ | 13,77 | 3.161.734 | 0 | 52 | 7,2 | 0 |
| silver | `load_silver_category.sql` | 1,93 | 2.984.885 | 102 | 809 | 3,4 | 0 |
| silver | `load_silver_brand.sql` | 1,52 | 2.984.885 | 1.744 | 455 | 2,6 | 0 |
| silver | `load_silver_seller.sql` | 1,78 | 2.984.885 | 59.161 | 358 | 3,0 | 0 |
| silver | `load_silver_product.sql` | 7,59 | 5.969.770 | 139.334 | 1.404 | 13,0 | 1.141 |
| silver | `load_silver_product_snapshot.sql` | 9,98 | 2.984.885 | 2.984.885 | 694 | 9,3 | 0 |
| silver | `load_silver_name_alias.sql` | 4,00 | 6.146.468 | 20.583 | 429 | 3,8 | 0 |
| gold | `01_load_gold_dim_date.sql` | 0,04 | 5.844 | 5.844 | 4 | 0,0 | 0 |
| gold | `02_load_gold_dim_category.sql` | 0,05 | 102 | 101 | 3 | 0,0 | 0 |
| gold | `03_load_gold_dim_brand.sql` | 0,07 | 1.745 | 1.106 | 18 | 0,0 | 0 |
| gold | `04_load_gold_dim_seller.sql` | 0,07 | 59.162 | 5.729 | 5 | 0,0 | 0 |
| gold | `05_load_gold_dim_product.sql` | 2,43 | 3.124.219 | 139.334 | 384 | 2,0 | 0 |
| gold | `06_load_gold_dim_reviewer.sql` | 0,29 | 176.849 | 84.446 | 30 | 0,2 | 0 |
| gold | `07_load_gold_fact_product_snapshot.sql` | 11,39 | 3.045.790 | 2.984.885 | 1.188 | 10,3 | 0 |
| gold | `08_load_gold_fact_product_daily.sql` | 28,28 | 8.458.718 | 2.456.180 | 1.751 | 43,6 | 2.624 |
| gold | `09_load_gold_fact_price_change.sql` | 3,86 | 6.002.538 | 198.575 | 1.365 | 6,0 | 771 |
| gold | `10_load_gold_fact_review.sql` | 2,18 | 3.194.502 | 176.831 | 385 | 2,3 | 0 |
| gold | `11_load_gold_fact_seller_daily.sql` | 3,09 | 5.486.825 | 146.464 | 286 | 4,1 | 52 |
| mart | `01_load_mart_kpi_daily.sql` | 1,11 | 2.673.591 | 27 | 45 | 1,0 | 0 |
| mart | `02_load_mart_category_daily.sql` | 1,13 | 2.667.875 | 2.727 | 77 | 1,3 | 0 |
| mart | `03_load_mart_brand_daily.sql` | 3,41 | 2.669.082 | 36.235 | 137 | 2,4 | 0 |
| mart | `04_load_mart_seller_daily.sql` | 4,81 | 5.289.240 | 146.379 | 316 | 5,5 | 58 |
| mart | `05_load_mart_price_discount_daily.sql` | 1,05 | 2.469.300 | 14.898 | 28 | 1,3 | 0 |
| mart | `06_load_mart_product_scorecard.sql` | 4,09 | 2.990.875 | 137.795 | 506 | 2,6 | 0 |
| mart | `07_load_mart_sale_event_product.sql` | 10,15 | 5.511.295 | 89.182 | 619 | 15,2 | 153 |
| mart | `08_load_mart_review_monthly.sql` | 0,61 | 261.378 | 5.552 | 28 | 0,3 | 0 |

Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).

![Loader](charts/loaders.png)

## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)

| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |
|---|---|---:|---:|---:|---:|
| setup | clickhouse_server | 62 | 90 | 421 | 3.079 |
| setup | kafka_1 | 21 | 80 | 517 | 3.079 |
| setup | spark_master | 0 | 1 | 378 | 3.079 |
| setup | spark_worker_1 | 0 | 0 | 172 | 3.079 |
| setup | spark_worker_2 | 0 | 0 | 174 | 3.079 |
| raw | clickhouse_server | 20 | 68 | 559 | 1.754 |
| raw | kafka_1 | 25 | 97 | 549 | 1.754 |
| raw | spark_master | 19 | 96 | 948 | 1.754 |
| raw | spark_worker_1 | 52 | 95 | 984 | 1.754 |
| raw | spark_worker_2 | 58 | 95 | 993 | 1.754 |
| bronze_spark | clickhouse_server | 28 | 60 | 608 | 3.152 |
| bronze_spark | kafka_1 | 18 | 95 | 545 | 3.152 |
| bronze_spark | spark_master | 8 | 95 | 888 | 3.152 |
| bronze_spark | spark_worker_1 | 5 | 21 | 535 | 3.152 |
| bronze_spark | spark_worker_2 | 63 | 82 | 633 | 3.152 |
| bronze_sql | clickhouse_server | 133 | 188 | 1.140 | 4.419 |
| bronze_sql | kafka_1 | 20 | 93 | 527 | 4.419 |
| bronze_sql | spark_master | 0 | 0 | 365 | 4.419 |
| bronze_sql | spark_worker_1 | 0 | 0 | 174 | 4.419 |
| bronze_sql | spark_worker_2 | 0 | 0 | 175 | 4.419 |
| silver | clickhouse_server | 96 | 162 | 1.305 | 4.584 |
| silver | kafka_1 | 1 | 1 | 459 | 4.584 |
| silver | spark_master | 0 | 1 | 365 | 4.584 |
| silver | spark_worker_1 | 0 | 0 | 174 | 4.584 |
| silver | spark_worker_2 | 0 | 0 | 175 | 4.584 |
| gold | clickhouse_server | 103 | 169 | 1.477 | 4.637 |
| gold | kafka_1 | 21 | 88 | 536 | 4.637 |
| gold | spark_master | 0 | 0 | 365 | 4.637 |
| gold | spark_worker_1 | 0 | 0 | 174 | 4.637 |
| gold | spark_worker_2 | 0 | 0 | 175 | 4.637 |
| mart | clickhouse_server | 124 | 179 | 1.043 | 4.934 |
| mart | kafka_1 | 8 | 28 | 475 | 4.934 |
| mart | spark_master | 0 | 0 | 364 | 4.934 |
| mart | spark_worker_1 | 0 | 0 | 175 | 4.934 |
| mart | spark_worker_2 | 0 | 0 | 175 | 4.934 |
| serve | clickhouse_server | 34 | 84 | 448 | 5.045 |
| serve | kafka_1 | 1 | 2 | 459 | 5.045 |
| serve | spark_master | 1 | 3 | 365 | 5.045 |
| serve | spark_worker_1 | 0 | 0 | 175 | 5.045 |
| serve | spark_worker_2 | 0 | 0 | 175 | 5.045 |

![Tài nguyên](charts/resources.png)

## 6. Truy vấn dashboard

43 truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). p50 **50 ms**, p95 **176 ms**, chậm nhất 605 ms, lỗi 0.

![Latency dashboard](charts/serve_latency.png)

## Nhận xét

<!-- nhận xét:start -->
- Từ mức này, throughput của các bước SQL đã ổn định: bronze SQL 97k dòng/s, silver 102k, mart 100k.
  - mart đạt throughput cao nhất trong 5 mức vì mức này chỉ có một ngày sale (9.9).
- Kafka → raw sản phẩm đạt 5.870 msg/s, thấp nhất trong 5 mức. Đây là nhiễu: RAM trống của Windows xuống 1,75 GB trong stage raw.
- Ở stage bronze Spark, worker 2 làm việc còn worker 1 rảnh. Job đọc JDBC với 1 partition nên chỉ dùng 1 executor; executor nằm ở worker nào là ngẫu nhiên.
<!-- nhận xét:end -->

<!-- opt:start -->
## 7. Thử tối ưu loader Spark (lượt o1, 2026-12-02)

_Sinh tự động bởi `scripts/py/render_report.py --opt 3M` từ `opt/summary.json` (chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._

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
| Kafka → raw | sản phẩm | r1 (gốc): 100k/batch, dedup RocksDB | 511,0 | – | 5.870 | r1 |
| Kafka → raw | sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 434,5 | **×1,18** | 6.904 | OK* (+50.000 dòng lặp: 2 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 319,0 | **×1,60** | 9.403 | OK* (+75.000 dòng lặp: 4 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | review | r1 (gốc): 50k/batch, dedup RocksDB | 57,8 | – | 3.119 | r1 |
| Kafka → raw | review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 74,4 | **×0,78** | 2.424 | OK |
| Kafka → raw | review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 49,1 | **×1,18** | 3.673 | OK |
| raw → bronze Spark | sản phẩm | r1 (gốc): batchsize 1000, 1 partition đọc | 686,0 | – | 4.351 | r1 |
| raw → bronze Spark | sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 382,3 | **×1,79** | 7.808 | OK |
| raw → bronze Spark | review | r1 (gốc): batchsize 1000, 1 partition đọc | 83,3 | – | 2.124 | r1 |
| raw → bronze Spark | review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 75,4 | **×1,10** | 2.347 | OK |

![r1 so với tối ưu](charts/opt_speedup.png)

### 7.2 Thời gian đi đâu: Kafka → raw

Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. *Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.

| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge | RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sản phẩm | r1 | 31 | 15,2 / 22,7 | 124 / 78,2 | 124 / 22 | 102,6 / 82,7 / 0,0 | 829 / 382 / 83 / 75 | 977 |
| sản phẩm | RA | 11 | 37,3 / 70,5 | 128 / 75,2 | 133 / 24 | 11,9 / 8,1 / 8,0 | 702 / 356 / 72 / 63 | 186 |
| sản phẩm | RB | 11 | 27,8 / 62,1 | 163 / 79,5 | 163 / 27 | 0,0 / 0,0 / 0,0 | 540 / 275 / 74 / 0 | 0 |
| review | r1 | 4 | 8,7 / 33,4 | 16 / 1,8 | 16 / 2 | 9,3 / 6,3 / 0,0 | 56 / 23 / 2 / 4 | 13 |
| review | RA | 2 | 6,6 / 56,9 | 12 / 2,8 | 19 / 3 | 2,5 / 1,2 / 1,2 | 61 / 26 / 3 / 4 | 11 |
| review | RB | 2 | 4,9 / 42,1 | 11 / 2,6 | 11 / 1 | 0,0 / 0,0 / 0,0 | 48 / 20 / 3 / 0 | 0 |

### 7.3 Thời gian đi đâu: raw → bronze Spark

| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) | Task: số / chạy / CPU / GC (s) |
|---|---|---:|---:|---:|---:|
| sản phẩm | r1 | 2.985 / 171,7 | 1.000 | 2.985 / 610 / 299,0 | 1 / 652 / 428 / 33 |
| sản phẩm | B12 | 150 / 72,0 | 19.899 | 155 / 29 / 84,5 | 2 / 690 / 512 / 59 |
| review | r1 | 178 / 13,4 | 994 | 178 / 32 / 11,4 | 3 / 60 / 23 / 2 |
| review | B12 | 10 / 1,8 | 17.685 | 15 / 1 / 1,0 | 4 / 75 / 30 / 3 |

### 7.5 Kiểm tra đúng đắn và tài nguyên

- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức (gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.
- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.
- Kết quả: mọi biến thể đạt. Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập `idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt này gồm cả phần chạy lại:
  - Kafka → raw sản phẩm RA: 2 INSERT lỗi, 2 lần task hỏng (~15,6 s task bị phí)
  - Kafka → raw sản phẩm RB: 4 INSERT lỗi, 4 lần task hỏng (~26,6 s task bị phí)
- RAM trống của Windows thấp nhất 976 MB ; RAM đỉnh của một Spark worker 1.023 MB (giới hạn 1.024 MB).

#### Nhận xét

<!-- tối ưu:start -->
- **RB (batch 300k + bỏ dedup) nhanh nhất cho raw sản phẩm: ×1,60.** Không còn shuffle và state store, nên tổng thời gian task giảm 829 → 541 s.
- **RA (batch 300k + changelog) chỉ nhanh hơn ×1,18**, dù changelog đã cắt commit RocksDB 102,6 → 11,9 s và checkpoint 977 → 186 MB, còn số batch giảm 31 → 11. Phần còn lại vẫn là shuffle + dedup (ghi shuffle 63 s, GC 72 s). Ở 1M, chạy lại cấu hình r1 hôm nay chậm hơn ngày 29/11 tới 15–37 %, nên cả RA lẫn RB thực ra còn nhanh hơn số trong bảng.
- **Review RA chậm hơn r1 (×0,78).** Mức 3M chỉ có 177k review. Batch 150k gom cả phần khởi động (JIT, JDBC, RocksDB) và phần lớn dữ liệu vào batch đầu (57 s). Batch cuối còn đọc dư message ngoài mức rồi lọc bỏ. Batch lớn chỉ có lợi khi backlog lớn.
- **B12 (bronze) ×1,79, kết quả trùng r1 từng dòng.** Số INSERT giảm 2.985 → 150, số merge giảm 610 → 29 (299 → 85 s). Tổng CPU task cao hơn r1 (512 so với 428 s) vì 2 task chạy song song, nhưng thời gian job gần như giảm một nửa.
- **INSERT lỗi tạm thời:** RA có 2, RB có 4 (`in rename: Permission denied` trên bind mount). Spark chạy lại task nên raw thừa 50.000 / 75.000 dòng lặp, khoảng 16 / 27 s task bị phí. Đủ đúng tập khóa của r1, và B12 đọc raw có dòng lặp vẫn ra bronze trùng r1. Đây là đúng câu chuyện at-least-once + idempotency key mà pipeline dựa vào.
<!-- tối ưu:end -->

<!-- opt:end -->
