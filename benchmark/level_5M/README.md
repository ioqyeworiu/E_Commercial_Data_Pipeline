# Mức 5M: 5.000.000 snapshot sản phẩm + 295.879 review

> Sinh tự động bởi `scripts/py/render_report.py` từ `level_5M/metrics/` (lượt `r1`). Số liệu không sửa tay; nhận xét viết ở cuối file.

Cắt từ topic benchmark tới `observed_at` ≤ **2026-10-15 08:48:37**. Offset kết thúc theo partition: sản phẩm `{'0': 1676897, '1': 1673666, '2': 1649437}`, review `{'0': 96161, '1': 96947, '2': 102771}`.

## 1. Tổng quan các stage

Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).

| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |
|---|---:|---:|---:|---:|
| Tạo DB + bảng | 16,1 | – | – | 0 |
| S1 Kafka → raw (Spark Structured Streaming) | 872,0 | 5.295.879 | 6.073 | 0 |
| S2a raw → bronze (Spark) | 1.202,5 | 5.260.574 | 4.375 | 0 |
| S2b raw → bronze (SQL, 3 lần) | 190,8 | 5.260.574 | 95.567 | 0 |
| S3 silver | 46,4 | 4.974.993 | 107.266 | 0 |
| S4 gold | 104,4 | 4.974.993 | 47.649 | 0 |
| S5 mart | 66,5 | 4.974.993 | 74.756 | 0 |
| S6 truy vấn dashboard | 21,9 | – | – | 0 |

![Thời gian từng stage](charts/stages.png)

## 2. S1 Kafka → raw: throughput, consumer lag, processing latency

| | Sản phẩm | Review |
|---|---:|---:|
| Thời gian job (s) | 736,8 | 85,5 |
| Throughput (message của mức / s) | 6.786 | 3.462 |
| Số batch có dữ liệu | 51 | 7 |
| Lag lúc bắt đầu (message) | 5.000.000 | 295.879 |
| Batch p50 (s) | 13,92 | 4,41 |
| Batch p95 (s) | 18,71 | 26,79 |
| Batch p99 (s) | 31,32 | 33,24 |
| Tỉ trọng addBatch | 0,954 | 0,873 |
| State dedup cuối (dòng) | 4.974.993 | 285.581 |
| State dedup cuối (MiB RAM) | 41,4 | 26,3 |

- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).
- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup theo state RocksDB và ghi JDBC vào ClickHouse.

![Lag](charts/raw_lag.png)

![Latency batch](charts/raw_batch_latency.png)

![Throughput](charts/raw_throughput.png)

Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):

```
raw_user_review	285581	285581
raw_product_snapshot	4974993	4974993
```

## 3. S2 raw → bronze: Spark và SQL

| | Spark (s) | SQL median (s) | SQL nhanh hơn |
|---|---:|---:|---:|
| Sản phẩm | 1.092,2 | 51,67 | 21,1× |
| Review | 87,2 | 3,37 | 25,9× |

Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): **PARITY OK**.

![Spark vs SQL](charts/bronze_spark_vs_sql.png)

## 4. S2b–S5 (SQL trong ClickHouse): từng file

Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy 3 lần); "truy vấn phụ" = TRUNCATE, đếm dòng, fingerprint parity.

| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| bronze_sql | `load_bronze_product_snapshot.sql` | 51,01 | 14.924.979 | 4.974.993 | 878 | 65,4 | 43 |
| bronze_sql | `load_bronze_review_snapshot.sql` | 2,85 | 285.581 | 285.581 | 216 | 2,4 | 0 |
| bronze_sql | truy vấn phụ | 22,95 | 5.260.574 | 0 | 53 | 11,3 | 0 |
| silver | `load_silver_category.sql` | 2,99 | 4.974.993 | 102 | 1.278 | 5,3 | 0 |
| silver | `load_silver_brand.sql` | 2,46 | 4.974.993 | 1.748 | 725 | 4,1 | 0 |
| silver | `load_silver_seller.sql` | 3,00 | 4.974.993 | 94.163 | 563 | 5,1 | 0 |
| silver | `load_silver_product.sql` | 11,22 | 9.949.986 | 142.399 | 1.417 | 19,9 | 2.292 |
| silver | `load_silver_product_snapshot.sql` | 15,99 | 4.974.993 | 4.974.993 | 691 | 15,1 | 0 |
| silver | `load_silver_name_alias.sql` | 6,87 | 10.196.792 | 20.619 | 429 | 6,9 | 0 |
| gold | `01_load_gold_dim_date.sql` | 0,29 | 5.844 | 5.844 | 4 | 0,2 | 0 |
| gold | `02_load_gold_dim_category.sql` | 0,20 | 102 | 101 | 3 | 0,0 | 0 |
| gold | `03_load_gold_dim_brand.sql` | 0,48 | 1.749 | 1.110 | 18 | 0,0 | 0 |
| gold | `04_load_gold_dim_seller.sql` | 0,08 | 94.164 | 5.736 | 5 | 0,0 | 0 |
| gold | `05_load_gold_dim_product.sql` | 3,22 | 5.117.392 | 142.399 | 388 | 2,6 | 0 |
| gold | `06_load_gold_dim_reviewer.sql` | 0,47 | 285.581 | 115.636 | 57 | 0,3 | 0 |
| gold | `07_load_gold_fact_product_snapshot.sql` | 17,44 | 5.070.904 | 4.974.993 | 1.563 | 16,3 | 0 |
| gold | `08_load_gold_fact_product_daily.sql` | 53,19 | 14.034.174 | 4.084.188 | 1.652 | 74,0 | 3.748 |
| gold | `09_load_gold_fact_price_change.sql` | 9,58 | 9.949.986 | 381.375 | 1.478 | 11,9 | 767 |
| gold | `10_load_gold_fact_review.sql` | 5,58 | 5.260.574 | 285.553 | 601 | 4,9 | 81 |
| gold | `11_load_gold_fact_seller_daily.sql` | 4,46 | 9.059.332 | 243.382 | 286 | 6,0 | 80 |
| mart | `01_load_mart_kpi_daily.sql` | 1,27 | 4.471.407 | 45 | 44 | 1,4 | 0 |
| mart | `02_load_mart_category_daily.sql` | 1,54 | 4.465.709 | 4.545 | 89 | 1,9 | 0 |
| mart | `03_load_mart_brand_daily.sql` | 2,93 | 4.466.920 | 60.309 | 167 | 3,1 | 0 |
| mart | `04_load_mart_seller_daily.sql` | 6,28 | 8.799.015 | 243.231 | 339 | 7,9 | 76 |
| mart | `05_load_mart_price_discount_daily.sql` | 1,23 | 4.084.334 | 25.068 | 21 | 1,6 | 0 |
| mart | `06_load_mart_product_scorecard.sql` | 5,45 | 4.900.507 | 139.722 | 501 | 4,9 | 89 |
| mart | `07_load_mart_sale_event_product.sql` | 43,97 | 9.083.662 | 181.527 | 1.226 | 70,8 | 1.503 |
| mart | `08_load_mart_review_monthly.sql` | 0,69 | 401.290 | 7.118 | 40 | 0,3 | 0 |

Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).

![Loader](charts/loaders.png)

## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)

| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |
|---|---|---:|---:|---:|---:|
| setup | clickhouse_server | 77 | 127 | 465 | 5.306 |
| setup | kafka_1 | 33 | 87 | 526 | 5.306 |
| setup | spark_master | 0 | 0 | 364 | 5.306 |
| setup | spark_worker_1 | 0 | 1 | 174 | 5.306 |
| setup | spark_worker_2 | 0 | 0 | 174 | 5.306 |
| raw | clickhouse_server | 22 | 73 | 575 | 3.743 |
| raw | kafka_1 | 20 | 97 | 556 | 3.743 |
| raw | spark_master | 13 | 92 | 941 | 3.743 |
| raw | spark_worker_1 | 54 | 94 | 998 | 3.743 |
| raw | spark_worker_2 | 54 | 94 | 1.015 | 3.743 |
| bronze_spark | clickhouse_server | 34 | 76 | 1.214 | 4.331 |
| bronze_spark | kafka_1 | 19 | 95 | 560 | 4.331 |
| bronze_spark | spark_master | 6 | 45 | 864 | 4.331 |
| bronze_spark | spark_worker_1 | 63 | 86 | 670 | 4.331 |
| bronze_spark | spark_worker_2 | 3 | 16 | 569 | 4.331 |
| bronze_sql | clickhouse_server | 129 | 188 | 1.155 | 4.218 |
| bronze_sql | kafka_1 | 16 | 93 | 557 | 4.218 |
| bronze_sql | spark_master | 0 | 0 | 340 | 4.218 |
| bronze_sql | spark_worker_1 | 0 | 0 | 180 | 4.218 |
| bronze_sql | spark_worker_2 | 0 | 0 | 173 | 4.218 |
| silver | clickhouse_server | 142 | 182 | 1.826 | 4.445 |
| silver | kafka_1 | 18 | 79 | 526 | 4.445 |
| silver | spark_master | 0 | 0 | 340 | 4.445 |
| silver | spark_worker_1 | 0 | 0 | 180 | 4.445 |
| silver | spark_worker_2 | 0 | 0 | 173 | 4.445 |
| gold | clickhouse_server | 121 | 185 | 1.664 | 4.527 |
| gold | kafka_1 | 16 | 91 | 539 | 4.527 |
| gold | spark_master | 0 | 0 | 340 | 4.527 |
| gold | spark_worker_1 | 0 | 0 | 180 | 4.527 |
| gold | spark_worker_2 | 0 | 0 | 173 | 4.527 |
| mart | clickhouse_server | 133 | 183 | 1.091 | 4.884 |
| mart | kafka_1 | 19 | 93 | 536 | 4.884 |
| mart | spark_master | 0 | 0 | 340 | 4.884 |
| mart | spark_worker_1 | 0 | 0 | 180 | 4.884 |
| mart | spark_worker_2 | 0 | 0 | 173 | 4.884 |
| serve | clickhouse_server | 27 | 46 | 438 | 5.008 |
| serve | kafka_1 | 26 | 84 | 528 | 5.008 |
| serve | spark_master | 0 | 0 | 340 | 5.008 |
| serve | spark_worker_1 | 0 | 0 | 180 | 5.008 |
| serve | spark_worker_2 | 0 | 0 | 173 | 5.008 |

![Tài nguyên](charts/resources.png)

## 6. Truy vấn dashboard

43 truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). p50 **49 ms**, p95 **160 ms**, chậm nhất 272 ms, lỗi 0.

![Latency dashboard](charts/serve_latency.png)

## Nhận xét

<!-- nhận xét:start -->
- Mức này có thêm ngày 10.10, nên `07_load_mart_sale_event_product` tăng từ 10 s lên 44 s (2 ngày sale × khoảng 90k sản phẩm). Throughput của mart giảm còn 75k dòng/s.
- Kafka → raw sản phẩm đạt 6.786 msg/s, cao nhất trong 5 mức. Batch p95 cũng thấp nhất, 18,7 s.
- gold `08_load_gold_fact_product_daily`: RAM đỉnh 1,65 GB, spill 3,7 GB.
<!-- nhận xét:end -->

<!-- opt:start -->
## 7. Thử tối ưu loader Spark (lượt o1, 2026-12-02)

_Sinh tự động bởi `scripts/py/render_report.py --opt 5M` từ `opt/summary.json` (chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._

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
| Kafka → raw | sản phẩm | r1 (gốc): 100k/batch, dedup RocksDB | 736,8 | – | 6.786 | r1 |
| Kafka → raw | sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 763,5 | **×0,96** | 6.548 | OK* (+100.000 dòng lặp: 4 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 490,4 | **×1,50** | 10.196 | OK |
| Kafka → raw | review | r1 (gốc): 50k/batch, dedup RocksDB | 85,5 | – | 3.462 | r1 |
| Kafka → raw | review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 68,0 | **×1,26** | 4.350 | OK |
| Kafka → raw | review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 58,6 | **×1,46** | 5.049 | OK |
| raw → bronze Spark | sản phẩm | r1 (gốc): batchsize 1000, 1 partition đọc | 1.092,2 | – | 4.555 | r1 |
| raw → bronze Spark | sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 618,1 | **×1,77** | 8.049 | OK |
| raw → bronze Spark | review | r1 (gốc): batchsize 1000, 1 partition đọc | 87,2 | – | 3.274 | r1 |
| raw → bronze Spark | review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 86,3 | **×1,01** | 3.308 | OK |

![r1 so với tối ưu](charts/opt_speedup.png)

### 7.2 Thời gian đi đâu: Kafka → raw

Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. *Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.

| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge | RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sản phẩm | r1 | 51 | 13,9 / 18,8 | 204 / 112,2 | 204 / 37 | 170,5 / 135,3 / 0,0 | 1.221 / 557 / 121 / 110 | 2.479 |
| sản phẩm | RA | 17 | 41,5 / 60,1 | 208 / 147,8 | 217 / 40 | 17,8 / 13,3 / 13,3 | 1.303 / 633 / 127 / 117 | 520 |
| sản phẩm | RB | 17 | 26,8 / 31,0 | 267 / 146,3 | 267 / 45 | 0,0 / 0,0 / 0,0 | 881 / 478 / 129 / 0 | 0 |
| review | r1 | 7 | 4,4 / 34,9 | 28 / 2,4 | 28 / 4 | 13,6 / 9,6 / 0,0 | 72 / 29 / 3 / 5 | 34 |
| review | RA | 3 | 12,6 / 49,0 | 20 / 4,5 | 27 / 3 | 3,4 / 2,0 / 2,0 | 74 / 33 / 3 / 6 | 18 |
| review | RB | 3 | 10,3 / 43,9 | 17 / 4,7 | 17 / 2 | 0,0 / 0,0 / 0,0 | 60 / 27 / 4 / 0 | 0 |

### 7.3 Thời gian đi đâu: raw → bronze Spark

| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) | Task: số / chạy / CPU / GC (s) |
|---|---|---:|---:|---:|---:|
| sản phẩm | r1 | 4.975 / 304,9 | 1.000 | 4.975 / 991 / 504,6 | 1 / 1.058 / 674 / 54 |
| sản phẩm | B12 | 250 / 134,4 | 19.900 | 250 / 46 / 136,4 | 2 / 1.146 / 846 / 101 |
| review | r1 | 286 / 19,3 | 999 | 286 / 53 / 19,0 | 3 / 70 / 28 / 2 |
| review | B12 | 16 / 2,7 | 17.849 | 16 / 2 / 1,7 | 4 / 88 / 38 / 4 |

### 7.5 Kiểm tra đúng đắn và tài nguyên

- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức (gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.
- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.
- Kết quả: mọi biến thể đạt. Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập `idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt này gồm cả phần chạy lại:
  - Kafka → raw sản phẩm RA: 4 INSERT lỗi, 4 lần task hỏng (~38,7 s task bị phí)
  - Kafka → raw sản phẩm RB: 1 INSERT lỗi, 1 lần task hỏng (~3,4 s task bị phí)
- RAM trống của Windows thấp nhất 548 MB ; RAM đỉnh của một Spark worker 1.024 MB (giới hạn 1.024 MB).

#### Nhận xét

<!-- tối ưu:start -->
- **RB ×1,50 (raw sản phẩm), B12 ×1,77 (bronze sản phẩm).** Kết quả đều đúng; bronze trùng r1 từng dòng.
- **RA không nhanh hơn r1 (×0,96)**, dù changelog vẫn làm đúng việc của nó: commit RocksDB 170,5 → 17,8 s, checkpoint 2,48 GB → 520 MB, số batch 51 → 17. Thời gian lại mất ở chỗ khác:
  - so với r1, CPU task tăng 14 %, thời gian INSERT phía ClickHouse tăng 32 % và merge tăng 22 %, khớp với độ lệch giữa hai ngày đo thấy ở 1M;
  - 4 INSERT lỗi tạm thời làm task chạy lại (khoảng 39 s task bị phí, raw thừa 100.000 dòng lặp);
  - RAM đỉnh của worker chạm 1.024 MB (giới hạn container). Batch 300k cộng state dedup ép sát giới hạn 1 GB, trong khi r1 chạy batch 100k.
- **Review lại hưởng lợi rõ ở mức này:** RA ×1,26, RB ×1,46. Có 286k review, nên batch 150k chỉ cần 3 batch thay vì 7.
- **B12:** INSERT 4.975 → 250, merge 991 → 46 (505 → 136 s). RAM trống của Windows thấp nhất 548 MB khi B12 chạy.
<!-- tối ưu:end -->

<!-- opt:end -->
