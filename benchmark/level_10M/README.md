# Mức 10M: 10.000.000 snapshot sản phẩm + 642.274 review

> Sinh tự động bởi `scripts/py/render_report.py` từ `level_10M/metrics/` (lượt `r1`). Số liệu không sửa tay; nhận xét viết ở cuối file.

Cắt từ topic benchmark tới `observed_at` ≤ **2026-11-27 21:13:16**. Offset kết thúc theo partition: sản phẩm `{'0': 3352905, '1': 3347799, '2': 3299296}`, review `{'0': 212870, '1': 210988, '2': 218416}`.

## 1. Tổng quan các stage

Dòng đầu vào: raw = message của mức (sản phẩm + review) ; bronze = dòng raw ; silver / gold / mart = dòng bronze snapshot sản phẩm. Throughput bronze SQL tính trên median 1 lần chạy (stage gồm 3 lần).

| Stage | Thời gian (s) | Dòng đầu vào | Throughput (dòng/s) | Exit |
|---|---:|---:|---:|---:|
| Tạo DB + bảng | 17,1 | – | – | 0 |
| S1 Kafka → raw (Spark Structured Streaming) | 1.768,5 | 10.642.274 | 6.018 | 0 |
| S2a raw → bronze (Spark) | 2.339,0 | 10.536.637 | 4.505 | 0 |
| S2b raw → bronze (SQL, 3 lần) | 365,3 | 10.536.637 | 94.411 | 0 |
| S3 silver | 98,8 | 9.949.905 | 100.728 | 0 |
| S4 gold | 190,7 | 9.949.905 | 52.189 | 0 |
| S5 mart | 140,5 | 9.949.905 | 70.818 | 0 |
| S6 truy vấn dashboard | 24,3 | – | – | 0 |
| Data quality (run_dq.sh all) | 233,3 | – | – | 0 |

![Thời gian từng stage](charts/stages.png)

## 2. S1 Kafka → raw: throughput, consumer lag, processing latency

| | Sản phẩm | Review |
|---|---:|---:|
| Thời gian job (s) | 1.568,9 | 147,7 |
| Throughput (message của mức / s) | 6.374 | 4.349 |
| Số batch có dữ liệu | 101 | 13 |
| Lag lúc bắt đầu (message) | 10.000.000 | 642.274 |
| Batch p50 (s) | 14,46 | 4,33 |
| Batch p95 (s) | 23,65 | 18,28 |
| Batch p99 (s) | 25,64 | 31,71 |
| Tỉ trọng addBatch | 0,962 | 0,894 |
| State dedup cuối (dòng) | 9.949.905 | 586.732 |
| State dedup cuối (MiB RAM) | 51,0 | 33,0 |

- **Throughput** = số message thuộc mức / thời gian job (từ lúc start tới khi lag của mức về 0).
- **Consumer lag** = Σ theo partition (offset kết thúc của mức − offset đã xử lý) sau mỗi batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch; `addBatch` gồm parse JSON, dedup theo state RocksDB và ghi JDBC vào ClickHouse.

![Lag](charts/raw_lag.png)

![Latency batch](charts/raw_batch_latency.png)

![Throughput](charts/raw_throughput.png)

Số dòng trong raw sau stage (bảng, dòng, khóa idempotency khác nhau):

```
raw_user_review	586732	586732
raw_product_snapshot	9949905	9949905
```

## 3. S2 raw → bronze: Spark và SQL

| | Spark (s) | SQL median (s) | SQL nhanh hơn |
|---|---:|---:|---:|
| Sản phẩm | 2.189,9 | 105,93 | 20,7× |
| Review | 123,6 | 5,67 | 21,8× |

Parity nội dung (count + Σ cityHash64 mọi cột trừ `ingested_at`): **PARITY OK**.

![Spark vs SQL](charts/bronze_spark_vs_sql.png)

## 4. S2b–S5 (SQL trong ClickHouse): từng file

Thứ tự = thứ tự chạy. Dòng `bronze_sql` là **trung bình 1 lần** (stage chạy 3 lần); "truy vấn phụ" = TRUNCATE, đếm dòng, fingerprint parity.

| Stage | File | Thời gian (s) | Dòng đọc | Dòng ghi | RAM đỉnh (MiB) | CPU (s) | Spill (MiB) |
|---|---|---:|---:|---:|---:|---:|---:|
| bronze_sql | `load_bronze_product_snapshot.sql` | 105,08 | 29.849.715 | 9.949.905 | 909 | 130,8 | 86 |
| bronze_sql | `load_bronze_review_snapshot.sql` | 5,11 | 586.732 | 586.732 | 394 | 4,7 | 0 |
| bronze_sql | truy vấn phụ | 28,29 | 10.536.637 | 0 | 54 | 18,6 | 0 |
| silver | `load_silver_category.sql` | 9,37 | 19.899.810 | 101 | 1.365 | 15,6 | 1.593 |
| silver | `load_silver_brand.sql` | 5,82 | 9.949.905 | 1.791 | 1.448 | 10,1 | 0 |
| silver | `load_silver_seller.sql` | 6,32 | 9.949.905 | 178.300 | 1.082 | 10,9 | 0 |
| silver | `load_silver_product.sql` | 21,26 | 19.899.810 | 155.903 | 1.770 | 38,5 | 4.612 |
| silver | `load_silver_product_snapshot.sql` | 41,07 | 9.949.905 | 9.949.905 | 694 | 31,7 | 0 |
| silver | `load_silver_name_alias.sql` | 9,98 | 20.315.416 | 20.784 | 431 | 10,4 | 0 |
| gold | `01_load_gold_dim_date.sql` | 0,05 | 5.844 | 5.844 | 4 | 0,0 | 0 |
| gold | `02_load_gold_dim_category.sql` | 0,05 | 101 | 101 | 3 | 0,0 | 0 |
| gold | `03_load_gold_dim_brand.sql` | 0,07 | 1.792 | 1.139 | 19 | 0,0 | 0 |
| gold | `04_load_gold_dim_seller.sql` | 0,08 | 178.301 | 5.758 | 5 | 0,0 | 0 |
| gold | `05_load_gold_dim_product.sql` | 4,93 | 10.105.808 | 155.903 | 417 | 4,0 | 0 |
| gold | `06_load_gold_dim_reviewer.sql` | 0,64 | 586.732 | 172.582 | 85 | 0,6 | 0 |
| gold | `07_load_gold_fact_product_snapshot.sql` | 34,88 | 10.129.996 | 9.949.905 | 1.651 | 32,4 | 0 |
| gold | `08_load_gold_fact_product_daily.sql` | 111,42 | 28.080.931 | 8.181.121 | 2.563 | 153,5 | 8.822 |
| gold | `09_load_gold_fact_price_change.sql` | 15,40 | 20.774.907 | 725.097 | 1.962 | 22,7 | 2.261 |
| gold | `10_load_gold_fact_review.sql` | 6,49 | 10.536.637 | 586.669 | 1.114 | 7,4 | 97 |
| gold | `11_load_gold_fact_seller_daily.sql` | 7,91 | 18.131.026 | 478.389 | 320 | 10,6 | 182 |
| mart | `01_load_mart_kpi_daily.sql` | 2,66 | 8.912.062 | 88 | 136 | 3,2 | 0 |
| mart | `02_load_mart_category_daily.sql` | 3,38 | 8.906.407 | 8.888 | 175 | 4,5 | 0 |
| mart | `03_load_mart_brand_daily.sql` | 6,45 | 8.907.647 | 118.688 | 290 | 8,5 | 100 |
| mart | `04_load_mart_seller_daily.sql` | 11,13 | 17.571.675 | 478.109 | 329 | 15,3 | 182 |
| mart | `05_load_mart_price_discount_daily.sql` | 2,17 | 8.181.310 | 49.667 | 72 | 3,3 | 0 |
| mart | `06_load_mart_product_scorecard.sql` | 7,72 | 9.655.876 | 150.000 | 552 | 7,9 | 139 |
| mart | `07_load_mart_sale_event_product.sql` | 102,86 | 18.155.558 | 372.488 | 1.345 | 175,4 | 3.722 |
| mart | `08_load_mart_review_monthly.sql` | 0,70 | 759.352 | 9.155 | 84 | 0,5 | 0 |

Nguồn: `system.query_log` (lọc theo `log_comment = bench|run|mức|stage|file`). Thời gian ở đây là thời gian server; biểu đồ dưới dùng thời gian tường mỗi file (gồm khởi động clickhouse-client).

![Loader](charts/loaders.png)

## 5. Tài nguyên container (docker stats, khoảng 5 s một mẫu)

| Stage | Container | CPU trung bình (%) | CPU p95 (%) | RAM đỉnh (MiB) | RAM trống Windows thấp nhất (MiB) |
|---|---|---:|---:|---:|---:|
| setup | clickhouse_server | 48 | 94 | 468 | 4.507 |
| setup | kafka_1 | 32 | 84 | 550 | 4.507 |
| setup | spark_master | 0 | 0 | 330 | 4.507 |
| setup | spark_worker_1 | 0 | 0 | 180 | 4.507 |
| setup | spark_worker_2 | 0 | 0 | 165 | 4.507 |
| raw | clickhouse_server | 24 | 75 | 629 | 3.229 |
| raw | kafka_1 | 22 | 97 | 573 | 3.229 |
| raw | spark_master | 10 | 69 | 941 | 3.229 |
| raw | spark_worker_1 | 55 | 95 | 1.020 | 3.229 |
| raw | spark_worker_2 | 59 | 96 | 995 | 3.229 |
| bronze_spark | clickhouse_server | 37 | 100 | 1.786 | 3.719 |
| bronze_spark | kafka_1 | 19 | 96 | 578 | 3.719 |
| bronze_spark | spark_master | 3 | 3 | 866 | 3.719 |
| bronze_spark | spark_worker_1 | 63 | 75 | 589 | 3.719 |
| bronze_spark | spark_worker_2 | 4 | 22 | 663 | 3.719 |
| bronze_sql | clickhouse_server | 143 | 188 | 1.210 | 3.826 |
| bronze_sql | kafka_1 | 20 | 96 | 573 | 3.826 |
| bronze_sql | spark_master | 0 | 0 | 338 | 3.826 |
| bronze_sql | spark_worker_1 | 0 | 0 | 160 | 3.826 |
| bronze_sql | spark_worker_2 | 0 | 0 | 166 | 3.826 |
| silver | clickhouse_server | 133 | 183 | 1.855 | 4.115 |
| silver | kafka_1 | 18 | 76 | 535 | 4.115 |
| silver | spark_master | 0 | 0 | 338 | 4.115 |
| silver | spark_worker_1 | 0 | 0 | 160 | 4.115 |
| silver | spark_worker_2 | 0 | 0 | 166 | 4.115 |
| gold | clickhouse_server | 131 | 188 | 2.188 | 3.671 |
| gold | kafka_1 | 18 | 96 | 558 | 3.671 |
| gold | spark_master | 0 | 0 | 338 | 3.671 |
| gold | spark_worker_1 | 0 | 0 | 160 | 3.671 |
| gold | spark_worker_2 | 0 | 0 | 166 | 3.671 |
| mart | clickhouse_server | 139 | 188 | 1.703 | 4.164 |
| mart | kafka_1 | 17 | 94 | 561 | 4.164 |
| mart | spark_master | 0 | 0 | 338 | 4.164 |
| mart | spark_worker_1 | 0 | 0 | 160 | 4.164 |
| mart | spark_worker_2 | 0 | 0 | 166 | 4.164 |
| serve | clickhouse_server | 30 | 52 | 459 | 4.571 |
| serve | kafka_1 | 1 | 2 | 486 | 4.571 |
| serve | spark_master | 0 | 0 | 338 | 4.571 |
| serve | spark_worker_1 | 0 | 0 | 159 | 4.571 |
| serve | spark_worker_2 | 0 | 0 | 166 | 4.571 |
| dq | clickhouse_server | 134 | 182 | 1.376 | 4.433 |
| dq | kafka_1 | 17 | 95 | 566 | 4.433 |
| dq | spark_master | 0 | 0 | 338 | 4.433 |
| dq | spark_worker_1 | 0 | 0 | 159 | 4.433 |
| dq | spark_worker_2 | 0 | 0 | 166 | 4.433 |

![Tài nguyên](charts/resources.png)

## 6. Truy vấn dashboard

43 truy vấn × 3 lần, gọi thẳng hàm truy vấn của dashboard (bỏ cache Streamlit). p50 **56 ms**, p95 **169 ms**, chậm nhất 397 ms, lỗi 0.

![Latency dashboard](charts/serve_latency.png)

## Nhận xét

<!-- nhận xét:start -->
- Kafka → raw mất 26 phút cho 10 triệu message, chiếm 76 % thời gian end-to-end (37,5 phút với bronze SQL).
- Mức này có đủ 4 sự kiện 9.9, 10.10, 11.11 và Black Friday, nên `07_load_mart_sale_event_product` mất 103 s.
- **gold `08_load_gold_fact_product_daily` dùng RAM đỉnh 2,56 GB, sát giới hạn 3 GB của ClickHouse.** Đây là chỗ sẽ gãy đầu tiên nếu dữ liệu tăng thêm.
- DQ chạy 276 check trong 233 s: 217 PASS, 13 WARN, 15 FAIL. Cách phân loại các FAIL ở README tổng, mục 5.7; báo cáo đầy đủ ở `dq/`.
- Kiểm chứng dashboard trên `bench_warehouse`:
  - smoke test 43/43 truy vấn và 6/6 trang không lỗi, sau khi sửa lỗi [4.4] với Black Friday;
  - `mart_kpi_daily` cho thấy ngày sale bán gấp 3,7–5,4 lần ngày thường, và cuối tuần cao hơn ngày thường;
  - dữ liệu của bảng `mart_kpi_daily` lưu ở `metrics/kpi_daily.tsv`.
  - Bản hiện tại của file này được xuất sau khi sửa quy tắc `is_reliable_day` ngày 29/11: 86/88 ngày tin cậy. Lúc đo, quy tắc cũ chỉ giữ 15/88 ngày (README tổng, mục 5.7).
<!-- nhận xét:end -->

<!-- opt:start -->
## 7. Thử tối ưu loader Spark (lượt o1, 2026-12-02)

_Sinh tự động bởi `scripts/py/render_report.py --opt 10M` từ `opt/summary.json` (chạy: `scripts/33_run_opt_all.sh`). Cùng cụm, cùng topic Kafka với r1, ghi vào DB riêng `bench_opt`. Giây = thời gian job, không tính khởi động spark-submit. ×N = nhanh hơn r1 N lần._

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
| Kafka → raw | sản phẩm | r1 (gốc): 100k/batch, dedup RocksDB | 1.568,9 | – | – | 6.374 | r1 |
| Kafka → raw | sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 1.624,8 | **×0,97** | ×1,18 | 6.154 | OK* (+350.000 dòng lặp: 12 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 989,5 | **×1,59** | ×1,93 | 10.106 | OK* (+50.000 dòng lặp: 6 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | review | r1 (gốc): 50k/batch, dedup RocksDB | 147,7 | – | – | 4.349 | r1 |
| Kafka → raw | review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 96,1 | **×1,54** | – | 6.683 | OK |
| Kafka → raw | review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 84,6 | **×1,75** | – | 7.590 | OK |
| raw → bronze Spark | sản phẩm | r1 (gốc): batchsize 1000, 1 partition đọc | 2.189,9 | – | – | 4.544 | r1 |
| raw → bronze Spark | sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 1.585,9 | **×1,38** | – | 7.321 | OK* (+1.660.000 dòng lặp: 1 INSERT lỗi tạm thời, Spark chạy lại task) |
| raw → bronze Spark | review | r1 (gốc): batchsize 1000, 1 partition đọc | 123,6 | – | – | 4.747 | r1 |
| raw → bronze Spark | review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 106,0 | **×1,17** | – | 5.536 | OK |

![r1 so với tối ưu](charts/opt_speedup.png)

### 7.2 Thời gian đi đâu: Kafka → raw

Cộng mọi batch. *RocksDB commit* gồm *đồng bộ file* (chép SST lên checkpoint) và *changelog*. *Task* = tổng thời gian chạy của mọi task Spark (2 core chạy song song), lấy từ event log.

| Dữ liệu | Biến thể | Batch | Batch p50 / p95 (s) | INSERT (lần / s phía server) | Part mới / merge | RocksDB commit / đồng bộ file / changelog (s) | Task: chạy / CPU / GC / ghi shuffle (s) | Checkpoint (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| sản phẩm | r1 | 101 | 14,5 / 23,6 | 404 / 237,0 | 404 / 76 | 481,7 / 410,7 / 0,0 | 2.686 / 1.169 / 259 / 224 | 8.323 |
| sản phẩm | R0 | 101 | 17,6 / 27,4 | 404 / 299,7 | 412 / 76 | 550,0 / 470,4 / 0,0 | 3.175 / 1.327 / 291 / 273 | 8.149 |
| sản phẩm | RA | 34 | 44,0 / 63,9 | 424 / 270,3 | 434 / 82 | 33,8 / 25,7 / 25,7 | 2.718 / 1.294 / 274 / 249 | 1.655 |
| sản phẩm | RB | 34 | 27,9 / 34,3 | 536 / 307,4 | 536 / 93 | 0,0 / 0,0 / 0,0 | 1.810 / 972 / 266 / 0 | 0 |
| review | r1 | 13 | 4,3 / 7,1 | 52 / 4,8 | 52 / 9 | 25,2 / 18,4 / 0,0 | 115 / 48 / 5 / 8 | 122 |
| review | RA | 5 | 12,6 / 49,2 | 36 / 9,6 | 42 / 7 | 5,6 / 4,0 / 4,0 | 120 / 57 / 5 / 10 | 36 |
| review | RB | 5 | 10,6 / 47,1 | 38 / 13,4 | 38 / 6 | 0,0 / 0,0 / 0,0 | 101 / 48 / 6 / 0 | 0 |

### 7.3 Thời gian đi đâu: raw → bronze Spark

| Dữ liệu | Biến thể | INSERT (lần / s phía server) | Dòng / INSERT | Part mới / merge (lần / s) | Task: số / chạy / CPU / GC (s) |
|---|---|---:|---:|---:|---:|
| sản phẩm | r1 | 9.950 / 617,2 | 1.000 | 9.950 / 2.043 / 1.037,7 | 1 / 2.135 / 1.359 / 103 |
| sản phẩm | B12 | 581 / 288,4 | 19.983 | 589 / 111 / 350,1 | 4 / 2.667 / 1.622 / 214 |
| review | r1 | 588 / 44,9 | 998 | 588 / 110 / 43,7 | 3 / 126 / 51 / 2 |
| review | B12 | 30 / 5,4 | 19.558 | 34 / 5 / 6,7 | 4 / 125 / 62 / 5 |

### 7.4 Mốc cùng ngày: r1 chạy lại (sản phẩm)

R0 = cấu hình r1 chạy lại sau RA / RB / B12 trong cùng lượt o1, để tách độ lệch giữa hai ngày đo khỏi tác động của các cách tối ưu. Cột *so với cùng ngày* chia cho R0.

| Bước | Biến thể | Cấu hình | Giây | Nhanh hơn r1 | So với cùng ngày | Kiểm tra |
|---|---|---|---:|---:|---:|---|
| Kafka → raw | r1 (gốc) | 100k/batch, dedup RocksDB | 1.568,9 | – | – | r1 |
| Kafka → raw | R0 = r1 chạy lại | 100k/batch, dedup RocksDB | 1.913,1 | **×0,82** | ×1,00 | OK |
| Kafka → raw | RA: cách 3 + 4 | 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 1.624,8 | **×0,97** | ×1,18 | OK* (+350.000 dòng lặp: 12 INSERT lỗi tạm thời, Spark chạy lại task) |
| Kafka → raw | RB: cách 3 + 5 | 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 989,5 | **×1,59** | ×1,93 | OK* (+50.000 dòng lặp: 6 INSERT lỗi tạm thời, Spark chạy lại task) |
| raw → bronze Spark | r1 (gốc) | batchsize 1000, 1 partition đọc | 2.189,9 | – | – | r1 |
| raw → bronze Spark | B12: cách 1 + 2 | batchsize 20000, 2 partition đọc | 1.585,9 | **×1,38** | – | OK* (+1.660.000 dòng lặp: 1 INSERT lỗi tạm thời, Spark chạy lại task) |

![Tách tác động từng cách](charts/opt_ablation.png)

### 7.5 Kiểm tra đúng đắn và tài nguyên

- Raw: biến thể giữ dedup có số dòng **bằng r1**. Biến thể bỏ dedup có số dòng bằng số message của mức (gồm bản Kafka gửi lặp), còn số `idempotency_key` khác nhau vẫn bằng r1.
- Bronze: hash nội dung (mọi cột trừ `ingested_at`) **trùng r1** → cùng một kết quả, chỉ nhanh hơn.
- Kết quả: mọi biến thể đạt. Một số lượt gặp lỗi INSERT tạm thời của ClickHouse trên bind mount Windows (`in rename: Permission denied`; ngày r1 29/11 không có lỗi nào trong 28.842 INSERT). Spark chạy lại cả task, nên các INSERT đã xong của task được gửi lại → dòng lặp nguyên văn (`OK*`, ghi JDBC là at-least-once). Raw vẫn đủ đúng tập `idempotency_key` của r1 ; bronze loại trùng theo khóa nên kết quả vẫn trùng r1. Thời gian của các lượt này gồm cả phần chạy lại:
  - Kafka → raw sản phẩm R0: 7 INSERT lỗi, 7 lần task hỏng (~40,3 s task bị phí)
  - Kafka → raw sản phẩm RA: 12 INSERT lỗi, 12 lần task hỏng (~116,7 s task bị phí)
  - Kafka → raw sản phẩm RB: 6 INSERT lỗi, 6 lần task hỏng (~35,9 s task bị phí)
  - raw → bronze Spark sản phẩm B12: 1 INSERT lỗi, 2 lần task hỏng (~497,9 s task bị phí)
- RAM trống của Windows thấp nhất 400 MB ; RAM đỉnh của một Spark worker 1.023 MB (giới hạn 1.024 MB).

#### Nhận xét

<!-- tối ưu:start -->
- **Mốc cùng ngày cho thấy hôm nay máy chậm hơn 22 %.** Chạy lại đúng cấu hình r1 (R0) mất 1.913 s, so với r1 1.569 s: CPU task +14 %, INSERT phía ClickHouse +26 %, merge +23 %, cộng thêm 7 INSERT lỗi. So với R0, **RB nhanh hơn ×1,93, RA nhanh hơn ×1,18**. Cột *nhanh hơn r1* đánh giá thấp cả hai.
- **RB (batch 300k + bỏ dedup) cho raw sản phẩm 989,5 s.** Không còn shuffle và state store, nên tổng thời gian task giảm 2.687 → 1.810 s. Raw có 10.050.000 dòng:
  - 50.095 bản Kafka gửi lặp, đã nằm trong 10 triệu message của mức;
  - 50.000 dòng lặp do 6 INSERT lỗi làm task chạy lại.
  Bronze loại hết theo `idempotency_key`.
- **RA (batch 300k + changelog):** changelog cắt commit RocksDB 550 → 34 s (đồng bộ file 470 → 26 s), checkpoint 8,1 GB → 1,66 GB, số batch 101 → 34. Phần lợi bị kéo lại bởi:
  - 12 INSERT lỗi tạm thời (350.000 dòng lặp, khoảng 117 s task bị phí);
  - RAM worker chạm 1.023 MB;
  - RAM trống của Windows xuống 400 MB.
  Phần còn lại của chi phí là chính shuffle + dedup.
- **B12 đo được 1.585,9 s (×1,38), nhưng con số này gồm một task hỏng phải chạy lại.**
  - Task 1 lỗi `rename` sau 8 phút. Spark chạy lại từ đầu và gửi lại 1,66 triệu dòng (83 INSERT), phí khoảng 498 s task.
  - Task dài nhất chạy sạch mất 1.141 s, nên một lượt sạch ước khoảng 1.200 s, tức khoảng ×1,8 như các mức khác. Đây là **ước tính**, không phải số đo.
  - Lần chạy đầu (giữ ở `opt/bronze_B12_try1/`) mất 2.089 s, task 0 hỏng 3 lần, phí khoảng 19 phút. Lần đó báo sai `SAI` do lỗi trong hàm kiểm tra (hash của dòng có cột NULL là NULL nên DISTINCT gộp nhầm), dữ liệu không sai. Hàm kiểm tra đã sửa; nội dung bronze trùng r1 ở cả hai lần.
- **Cách 2 có giới hạn bộ nhớ phía ClickHouse.** Điều kiện `cityHash64(url_id) % 2 = i` lọc *sau* câu loại trùng, nên mỗi partition chạy cả câu dedup trên toàn bộ raw: khoảng 1,5 GB mỗi câu. Ở 10M, 2 câu chạy song song vượt giới hạn 3 GB của ClickHouse (lỗi 241, task được chạy lại ngay). Muốn tăng số partition thì phải đẩy điều kiện vào trong câu dedup.
- **INSERT lỗi tạm thời tăng theo kích thước:** 10M có 7 / 12 / 6 lỗi mỗi job raw. Mỗi lần chạy lại một task raw (≤ 3 INSERT) chỉ tốn vài giây, nhưng một task bronze (khoảng 250 INSERT) tốn hàng phút. Task càng lớn thì cái giá của at-least-once càng đắt.
<!-- tối ưu:end -->

<!-- opt:end -->
