# Mức 1M: 1.000.000 snapshot sản phẩm + 55.963 review

> Sinh tự động bởi `scripts/py/render_report.py` từ `level_1M/metrics/` (lượt `r1`). Số liệu không sửa tay; nhận xét viết ở cuối file.

Cắt từ topic benchmark tới `observed_at` ≤ **2026-09-09 14:28:59**. Offset kết thúc theo partition: sản phẩm `{'0': 335488, '1': 334598, '2': 329914}`, review `{'0': 19488, '1': 16552, '2': 19923}`.

## 1. Tổng quan các stage

Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).

| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |
|---|---:|---:|---:|---:|
| Tạo DB + bảng | 7,5 | – | – | 0 |
| S1 Kafka → raw (Spark Structured Streaming) | 249,9 | 1.055.963 | 4.226 | 0 |
| S2a raw → bronze (Spark) | 362,9 | 1.050.562 | 2.895 | 0 |
| S2b raw → bronze (SQL, 3 lần) | 47,3 | 1.050.562 | 84.791 | 0 |
| S3 silver | 16,4 | 994.910 | 60.814 | 0 |
| S4 gold | 28,2 | 994.910 | 35.318 | 0 |
| S5 mart | 19,1 | 994.910 | 52.117 | 0 |
| S6 truy vấn dashboard | 22,5 | – | – | 0 |

![Thời gian từng stage](charts/stages.png)

## 2. S1 Kafka → raw: throughput, consumer lag, processing latency

| | Sản phẩm | Review |
|---|---:|---:|
| Thời gian job (s) | 165,3 | 38,2 |
| Throughput (message của mức / s) | 6.050 | 1.465 |
| Số batch có dữ liệu | 11 | 2 |
| Lag lúc bắt đầu (message) | 1.000.000 | 55.963 |
| Batch p50 (s) | 12,79 | 17,92 |
| Batch p95 (s) | 28,17 | 29,96 |
| Batch p99 (s) | 39,05 | 31,03 |
| Tỉ trọng addBatch | 0,926 | 0,842 |
| State dedup cuối (dòng) | 994.910 | 55.652 |
| State dedup cuối (MiB RAM) | 33,8 | 0,4 |

- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).
- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup theo state RocksDB và ghi JDBC vào ClickHouse.

![Lag](charts/raw_lag.png)

![Latency batch](charts/raw_batch_latency.png)

![Throughput](charts/raw_throughput.png)

Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):

```
raw_user_review	55652	55652
raw_product_snapshot	994910	994910
```

## 3. S2 raw → bronze: Spark và SQL

| | Spark (s) | SQL median (s) | SQL nhanh hơn |
|---|---:|---:|---:|
| Sản phẩm | 275,4 | 11,38 | 24,2× |
| Review | 68,0 | 1,01 | 67,5× |

Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): **PARITY OK**.

![Spark vs SQL](charts/bronze_spark_vs_sql.png)

## 4. S2b–S5 (SQL trong ClickHouse): từng file

Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy 3 lần); "truy vấn phụ" = TRUNCATE, đếm dòng, fingerprint parity.

| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| bronze_sql | `load_bronze_product_snapshot.sql` | 11,47 | 2.984.730 | 994.910 | 868 | 14,9 | 0 |
| bronze_sql | `load_bronze_review_snapshot.sql` | 0,66 | 55.652 | 55.652 | 74 | 0,5 | 0 |
| bronze_sql | truy vấn phụ | 5,03 | 1.050.562 | 0 | 51 | 1,7 | 0 |
| silver | `load_silver_category.sql` | 0,59 | 994.910 | 102 | 350 | 1,0 | 0 |
| silver | `load_silver_brand.sql` | 0,61 | 994.910 | 1.739 | 168 | 1,0 | 0 |
| silver | `load_silver_seller.sql` | 0,70 | 994.910 | 23.218 | 149 | 1,0 | 0 |
| silver | `load_silver_product.sql` | 3,26 | 994.910 | 136.300 | 977 | 5,0 | 0 |
| silver | `load_silver_product_snapshot.sql` | 3,78 | 994.910 | 994.910 | 504 | 3,4 | 0 |
| silver | `load_silver_name_alias.sql` | 3,41 | 2.094.614 | 20.580 | 428 | 2,9 | 0 |
| gold | `01_load_gold_dim_date.sql` | 0,06 | 5.844 | 5.844 | 4 | 0,0 | 0 |
| gold | `02_load_gold_dim_category.sql` | 0,08 | 102 | 101 | 3 | 0,0 | 0 |
| gold | `03_load_gold_dim_brand.sql` | 0,11 | 1.740 | 1.104 | 18 | 0,0 | 0 |
| gold | `04_load_gold_dim_seller.sql` | 0,09 | 23.219 | 5.727 | 5 | 0,0 | 0 |
| gold | `05_load_gold_dim_product.sql` | 1,82 | 1.131.210 | 136.300 | 373 | 1,5 | 0 |
| gold | `06_load_gold_dim_reviewer.sql` | 0,16 | 55.652 | 35.305 | 17 | 0,1 | 0 |
| gold | `07_load_gold_fact_product_snapshot.sql` | 4,31 | 1.019.867 | 994.910 | 757 | 3,9 | 0 |
| gold | `08_load_gold_fact_product_daily.sql` | 8,38 | 1.011.294 | 822.445 | 897 | 12,0 | 336 |
| gold | `09_load_gold_fact_price_change.sql` | 1,62 | 1.011.294 | 69.713 | 625 | 2,1 | 0 |
| gold | `10_load_gold_fact_review.sql` | 1,20 | 1.066.946 | 55.645 | 204 | 1,1 | 0 |
| gold | `11_load_gold_fact_seller_daily.sql` | 0,89 | 1.850.123 | 48.832 | 98 | 1,2 | 0 |
| mart | `01_load_mart_kpi_daily.sql` | 0,87 | 914.386 | 9 | 28 | 0,6 | 0 |
| mart | `02_load_mart_category_daily.sql` | 0,70 | 908.652 | 909 | 41 | 0,5 | 0 |
| mart | `03_load_mart_brand_daily.sql` | 0,94 | 909.857 | 12.119 | 52 | 0,7 | 0 |
| mart | `04_load_mart_seller_daily.sql` | 1,97 | 1.802.040 | 48.803 | 118 | 1,2 | 0 |
| mart | `05_load_mart_price_discount_daily.sql` | 0,57 | 838.939 | 5.014 | 20 | 0,4 | 0 |
| mart | `06_load_mart_product_scorecard.sql` | 4,34 | 1.107.428 | 135.897 | 508 | 1,9 | 0 |
| mart | `07_load_mart_sale_event_product.sql` | 5,60 | 1.874.589 | 62.793 | 290 | 7,0 | 38 |
| mart | `08_load_mart_review_monthly.sql` | 0,41 | 91.051 | 4.141 | 20 | 0,1 | 0 |

Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).

![Loader](charts/loaders.png)

## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)

| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |
|---|---|---:|---:|---:|---:|
| setup | clickhouse_server | 20 | 20 | 373 | 3.985 |
| setup | kafka_1 | 1 | 1 | 440 | 3.985 |
| setup | spark_master | 3 | 4 | 378 | 3.985 |
| setup | spark_worker_1 | 0 | 0 | 170 | 3.985 |
| setup | spark_worker_2 | 0 | 0 | 171 | 3.985 |
| raw | clickhouse_server | 16 | 56 | 439 | 2.682 |
| raw | kafka_1 | 20 | 96 | 531 | 2.682 |
| raw | spark_master | 29 | 96 | 939 | 2.682 |
| raw | spark_worker_1 | 48 | 94 | 966 | 2.682 |
| raw | spark_worker_2 | 50 | 95 | 956 | 2.682 |
| bronze_spark | clickhouse_server | 26 | 60 | 548 | 1.814 |
| bronze_spark | kafka_1 | 22 | 97 | 529 | 1.814 |
| bronze_spark | spark_master | 16 | 97 | 900 | 1.814 |
| bronze_spark | spark_worker_1 | 54 | 96 | 536 | 1.814 |
| bronze_spark | spark_worker_2 | 12 | 90 | 548 | 1.814 |
| bronze_sql | clickhouse_server | 103 | 182 | 1.016 | 2.448 |
| bronze_sql | kafka_1 | 19 | 82 | 535 | 2.448 |
| bronze_sql | spark_master | 0 | 0 | 377 | 2.448 |
| bronze_sql | spark_worker_1 | 0 | 0 | 173 | 2.448 |
| bronze_sql | spark_worker_2 | 0 | 0 | 174 | 2.448 |
| silver | clickhouse_server | 97 | 134 | 682 | 2.560 |
| silver | kafka_1 | 8 | 18 | 443 | 2.560 |
| silver | spark_master | 0 | 0 | 377 | 2.560 |
| silver | spark_worker_1 | 0 | 0 | 173 | 2.560 |
| silver | spark_worker_2 | 0 | 0 | 174 | 2.560 |
| gold | clickhouse_server | 93 | 164 | 1.038 | 2.615 |
| gold | kafka_1 | 10 | 37 | 443 | 2.615 |
| gold | spark_master | 0 | 0 | 378 | 2.615 |
| gold | spark_worker_1 | 0 | 0 | 173 | 2.615 |
| gold | spark_worker_2 | 0 | 0 | 174 | 2.615 |
| mart | clickhouse_server | 92 | 159 | 638 | 2.825 |
| mart | kafka_1 | 13 | 40 | 443 | 2.825 |
| mart | spark_master | 0 | 0 | 378 | 2.825 |
| mart | spark_worker_1 | 0 | 0 | 173 | 2.825 |
| mart | spark_worker_2 | 0 | 0 | 174 | 2.825 |
| serve | clickhouse_server | 24 | 43 | 407 | 2.784 |
| serve | kafka_1 | 1 | 1 | 450 | 2.784 |
| serve | spark_master | 0 | 0 | 378 | 2.784 |
| serve | spark_worker_1 | 0 | 0 | 172 | 2.784 |
| serve | spark_worker_2 | 0 | 0 | 174 | 2.784 |

![Tài nguyên](charts/resources.png)

## 6. Truy vấn dashboard

43 truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). p50 **46 ms**, p95 **171 ms**, chậm nhất 363 ms, lỗi 0.

![Latency dashboard](charts/serve_latency.png)

## Nhận xét

<!-- nhận xét:start -->
- Ở mức nhỏ nhất, chi phí cố định chiếm phần lớn thời gian.
  - Kafka → raw review mất 38 s cho 56k message (1.465 msg/s), gần hết là thời gian khởi động Spark.
  - Batch review có p50 17,9 s vì cả job chỉ có vài batch, mà batch đầu gồm cả khởi động JDBC và RocksDB.
- Kafka → raw sản phẩm đã đạt 6.050 msg/s, ngang các mức lớn. Vậy giới hạn của S1 nằm ở job, không ở lượng dữ liệu (README tổng, mục 5.2).
- raw → bronze: SQL nhanh hơn Spark 24 lần với sản phẩm và 68 lần với review. 68 s của Spark cho review chủ yếu là thời gian khởi động.
- Mức này cắt lúc 9/9 14:29, nên chỉ chứa một phần ngày 9.9. Vì vậy `07_load_mart_sale_event_product` rất nhẹ, 5,6 s.
- RAM trống của Windows thấp nhất là 1,8 GB, trong stage bronze Spark.
<!-- nhận xét:end -->

<!-- opt:start -->
## 7. Thử tối ưu loader Spark (lượt o1, 2026-12-02)

_Sinh tự động bởi `scripts/py/render_report.py --opt 1M` từ `opt/summary.json` (chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._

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

*So với cùng ngày* = chia cho cấu hình r1 chạy lại trong cùng lượt o1 (R0 / R0b / B0, xem 7.4): loại được độ lệch giữa ngày đo r1 (29/11) và ngày đo o1.

| Bước | Dữ liệu | Cấu hình | Giây | Nhanh hơn r1 | So với cùng ngày | Dòng / s | Kiểm tra |
|---|---|---|---:|---:|---:|---:|---|
| Kafka → raw | sản phẩm | r1 (gốc): 100k/batch, dedup RocksDB | 165,3 | – | – | 6.050 | r1 |
| Kafka → raw | sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 164,4 | **×1,01** | ×1,27 | 6.084 | OK |
| Kafka → raw | sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 123,6 | **×1,34** | ×1,69 | 8.092 | OK |
| Kafka → raw | review | r1 (gốc): 50k/batch, dedup RocksDB | 38,2 | – | – | 1.465 | r1 |
| Kafka → raw | review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 44,3 | **×0,86** | – | 1.264 | OK |
| Kafka → raw | review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 39,5 | **×0,97** | – | 1.416 | OK |
| raw → bronze Spark | sản phẩm | r1 (gốc): batchsize 1000, 1 partition đọc | 275,4 | – | – | 3.613 | r1 |
| raw → bronze Spark | sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 153,6 | **×1,79** | ×1,81 | 6.479 | OK |
| raw → bronze Spark | review | r1 (gốc): batchsize 1000, 1 partition đọc | 68,0 | – | – | 818 | r1 |
| raw → bronze Spark | review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 64,6 | **×1,05** | – | 861 | OK |

![r1 so với tối ưu](charts/opt_speedup.png)

### 7.2 Thời gian đi đâu: Kafka → raw

Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. *Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.

| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge | RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sản phẩm | r1 | 11 | 12,8 / 41,8 | 44 / 18,8 | 44 / 7 | 28,7 / 20,5 / 0,0 | 246 / 115 / 24 / 23 | 154 |
| sản phẩm | R0 | 11 | 14,5 / 47,8 | 44 / 26,1 | 44 / 7 | 30,9 / 22,8 / 0,0 | 283 / 126 / 25 / 27 | 155 |
| sản phẩm | R0b | 11 | 16,7 / 53,0 | 44 / 30,4 | 51 / 8 | 34,1 / 25,0 / 0,0 | 340 / 151 / 29 / 36 | 155 |
| sản phẩm | R3 | 4 | 38,1 / 71,3 | 41 / 22,4 | 47 / 7 | 14,8 / 10,0 / 0,0 | 254 / 122 / 24 / 28 | 72 |
| sản phẩm | R4 | 11 | 13,6 / 49,8 | 53 / 25,3 | 57 / 8 | 11,2 / 8,2 / 8,2 | 260 / 123 / 24 / 25 | 62 |
| sản phẩm | R5 | 11 | 10,2 / 42,0 | 61 / 20,1 | 69 / 10 | 0,0 / 0,0 / 0,0 | 172 / 92 / 22 / 0 | 0 |
| sản phẩm | R5p | 11 | 10,1 / 44,5 | 61 / 35,7 | 67 / 11 | 0,0 / 0,0 / 0,0 | 208 / 101 / 27 / 0 | 0 |
| sản phẩm | RA | 4 | 39,5 / 70,4 | 41 / 24,5 | 49 / 8 | 4,6 / 3,2 / 3,2 | 254 / 126 / 25 / 23 | 62 |
| sản phẩm | RB | 4 | 25,5 / 58,6 | 54 / 24,8 | 54 / 8 | 0,0 / 0,0 / 0,0 | 189 / 99 / 24 / 0 | 0 |
| review | r1 | 2 | 4,5 / 31,3 | 8 / 0,7 | 8 / 1 | 5,3 / 3,4 / 0,0 | 35 / 14 / 1 / 1 | 4 |
| review | RA | 1 | 42,0 / 42,0 | 4 / 0,5 | 7 / 0 | 2,3 / 0,8 / 0,8 | 37 / 15 / 2 / 2 | 4 |
| review | RB | 1 | 36,9 / 36,9 | 3 / 0,3 | 3 / 0 | 0,0 / 0,0 / 0,0 | 33 / 14 / 1 / 0 | 0 |

### 7.3 Thời gian đi đâu: raw → bronze Spark

| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) | Task: số / chạy / CPU / GC (s) |
|---|---|---:|---:|---:|---:|
| sản phẩm | r1 | 995 / 63,9 | 1.000 | 995 / 189 / 108,6 | 1 / 245 / 159 / 12 |
| sản phẩm | B0 | 995 / 66,2 | 1.000 | 995 / 188 / 109,5 | 1 / 242 / 153 / 13 |
| sản phẩm | B1 | 50 / 17,4 | 19.898 | 59 / 8 / 12,6 | 1 / 163 / 120 / 16 |
| sản phẩm | B2 | 996 / 83,5 | 999 | 1.004 / 183 / 139,2 | 2 / 346 / 219 / 18 |
| sản phẩm | B12 | 51 / 21,8 | 19.508 | 57 / 8 / 16,8 | 2 / 234 / 166 / 21 |
| review | r1 | 56 / 4,0 | 994 | 56 / 10 / 3,3 | 3 / 34 / 13 / 1 |
| review | B12 | 4 / 0,5 | 13.913 | 4 / 0 / 0,0 | 4 / 54 / 21 / 2 |

### 7.4 Tách tác động từng cách (sản phẩm)

Mỗi biến thể chỉ đổi một chỗ so với r1. R0 / R0b / B0 = cấu hình r1 chạy lại cùng ngày với các biến thể (R0 đầu lượt, R0b sau các biến thể raw), để thấy độ lệch giữa hai ngày đo. Cột *so với cùng ngày* chia cho trung bình của các lượt chạy lại đó.

| Bước | Biến thể | Cấu hình | Giây | Nhanh hơn r1 | So với cùng ngày | Kiểm tra |
|---|---|---|---:|---:|---:|---|
| Kafka → raw | r1 (gốc) | 100k/batch, dedup RocksDB | 165,3 | – | – | r1 |
| Kafka → raw | R0 = r1 chạy lại | 100k/batch, dedup RocksDB | 190,9 | **×0,87** | ×1,10 | OK |
| Kafka → raw | R0b = r1 chạy lại lần 2 | 100k/batch, dedup RocksDB | 227,2 | **×0,73** | ×0,92 | OK |
| Kafka → raw | R3: cách 3 | 300k/batch, dedup RocksDB, INSERT ≤ 25k dòng | 165,8 | **×1,00** | ×1,26 | OK |
| Kafka → raw | R4: cách 4 | 100k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 179,6 | **×0,92** | ×1,16 | OK |
| Kafka → raw | R5: cách 5 | 100k/batch, không dedup, INSERT ≤ 25k dòng | 137,7 | **×1,20** | ×1,52 | OK |
| Kafka → raw | R5p: cách 5 + minPartitions | 100k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 142,0 | **×1,16** | ×1,47 | OK |
| Kafka → raw | RA: cách 3 + 4 | 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 164,4 | **×1,01** | ×1,27 | OK |
| Kafka → raw | RB: cách 3 + 5 | 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 123,6 | **×1,34** | ×1,69 | OK |
| raw → bronze Spark | r1 (gốc) | batchsize 1000, 1 partition đọc | 275,4 | – | – | r1 |
| raw → bronze Spark | B0 = r1 chạy lại | batchsize 1000, 1 partition đọc | 278,0 | **×0,99** | ×1,00 | OK |
| raw → bronze Spark | B1: cách 1 | batchsize 20000, 1 partition đọc | 197,7 | **×1,39** | ×1,41 | OK |
| raw → bronze Spark | B2: cách 2 | batchsize 1000, 2 partition đọc | 209,1 | **×1,32** | ×1,33 | OK |
| raw → bronze Spark | B12: cách 1 + 2 | batchsize 20000, 2 partition đọc | 153,6 | **×1,79** | ×1,81 | OK |

![Tách tác động từng cách](charts/opt_ablation.png)

### 7.5 Kiểm tra đúng đắn và tài nguyên

- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức (gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.
- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.
- Kết quả: mọi biến thể đạt. Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập `idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt này gồm cả phần chạy lại:
  - Kafka → raw sản phẩm R5p: 1 INSERT lỗi, 1 lần task hỏng (~4,5 s task bị phí)
- RAM trống của Windows thấp nhất 260 MB ; RAM đỉnh của một Spark worker 1.006 MB (giới hạn 1.024 MB).

#### Nhận xét

<!-- tối ưu:start -->
- **Hai ngày đo lệch nhau rõ.** Chạy lại đúng cấu hình r1 hôm nay: R0 190,9 s và R0b 227,2 s, so với r1 165,3 s (29/11). Như vậy máy chậm hơn 15–37 %. R0b rơi đúng lúc RAM trống của Windows chỉ còn 260 MB. Ở 1M, chênh lệch dưới khoảng 20 % so với r1 nằm trong vùng nhiễu, nên cột *so với cùng ngày* (chia cho trung bình R0 / R0b = 209 s) đáng tin hơn cột *nhanh hơn r1*.
- **Cách 5 (bỏ dedup) mạnh nhất cho raw.** R5 nhanh hơn ×1,52 so với cùng ngày, vì không còn shuffle (ghi shuffle 27 s → 0) và không còn state store (commit 31 s → 0). Tổng thời gian task giảm 283 → 172 s. Đổi lại, raw giữ 5.090 bản lặp (0,5 %) do Kafka gửi lặp, để bronze loại trùng theo `idempotency_key`.
- **`minPartitions` 6 không giúp.** R5p sinh 67 task thay vì 33. Mỗi task tốn thêm chi phí cố định (mở consumer Kafka, kết nối JDBC, câu dò schema), nên tổng thời gian task tăng 172 → 208 s và thời gian job không nhanh hơn R5. Nó vẫn nằm trong RB vì đã chốt cấu hình trước khi đo. Bỏ đi thì RB còn nhanh hơn một chút.
- **Cách 3 (batch 300k)** nhanh hơn ×1,26 so với cùng ngày. Số batch giảm 11 → 4, nên số lần commit RocksDB và chi phí cố định mỗi batch cũng giảm (commit 30,9 → 14,8 s, checkpoint 155 → 72 MB). Điều kiện là mỗi INSERT vẫn ≤ 25k dòng: lần đầu để INSERT 50k thì executor 500m bị OOM.
- **Cách 4 (changelog)** cắt thời gian commit RocksDB 30,9 → 11,2 s và checkpoint 155 → 62 MB. Nhưng ở 1M commit chỉ chiếm khoảng 10 % thời gian, nên job chỉ nhanh hơn ×1,16 so với cùng ngày. Cách này có ý nghĩa hơn ở mức lớn: ở 10M, r1 mất 411 s chỉ để đồng bộ file.
- **Bronze: hai cách cộng dồn gần như nhân nhau.**
  - B1 (batchsize 20k): ×1,41. Số INSERT giảm 995 → 50, số merge của ClickHouse 189 → 8 (109 → 13 s).
  - B2 (2 partition đọc): ×1,33 nhờ 2 task chạy song song, nhưng vẫn là 996 INSERT nhỏ và nhiều merge.
  - B12 (cả hai): ×1,81. Kết quả trùng r1 từng dòng.
  - Cái giá là heap: mỗi worker cần khoảng 890 MB (B0: 566 MB), sát giới hạn 1.024 MB, vì driver JDBC dựng cả batch thành một chuỗi SQL.
- **Review ở 1M (56k message) quá nhỏ để thấy tác dụng.** Thời gian chủ yếu là khởi động. RA review còn chậm hơn r1, vì batch đầu 150k gánh cả phần khởi động (JIT, JDBC, RocksDB), và batch cuối đọc dư message ngoài mức rồi lọc bỏ.
<!-- tối ưu:end -->

<!-- opt:end -->
