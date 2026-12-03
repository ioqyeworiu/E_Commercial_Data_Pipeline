# Load test pipeline theo tầng

Đo **throughput**, **consumer lag** và **processing latency** của từng tầng
`Kafka → raw → bronze → silver → gold → mart → dashboard` ở 5 mức dữ liệu: 1, 3, 5, 7 và 10 triệu snapshot sản phẩm.

- Dữ liệu: bộ giả lập Tiki tất định, xem [`dataset/DATASET.md`](dataset/DATASET.md) và báo cáo độ thật [`dataset/VALIDATION.md`](dataset/VALIDATION.md).
- Kế hoạch và tiến độ: [`PLAN.md`](PLAN.md), [`PROGRESS.md`](PROGRESS.md).

## 1. Phương pháp

### Nạp một lần, cắt mức theo thời gian

- 10.000.000 message snapshot (150.000 sản phẩm, gồm 50.000 bản gửi lặp 0,5%) và 642.274 message review được nạp **một lần** vào 2 topic `bench_product_data_changes` và `bench_user_review`, mỗi topic 3 partition. Producer dùng đúng cấu hình của crawler: `acks=all`, idempotence, `linger.ms=10`, snappy.
- Mức N = N message sản phẩm đầu tiên theo `observed_at`. Review thuộc mức là các message có `observed_at` không muộn hơn message thứ N.
- Offset kết thúc của mỗi mức theo từng partition lấy từ delivery report, rồi kiểm chéo bằng `offsets_for_times`. Kết quả ở `data/kafka_levels.json`.

### Mỗi mức chạy lại toàn bộ pipeline từ bảng rỗng

Mỗi mức chạy trong database riêng `bench_warehouse`, tạo bằng chính các file DDL của repo. Database `ecommercial_warehouse` không bị đụng tới.

| Stage | Cách chạy | Số đo |
|---|---|---|
| S1 Kafka → raw | `jobs/load_raw_bench.py`: bản sao job `a_raw`, chỉ khác phần I/O (db, topic, checkpoint riêng, `maxOffsetsPerTrigger` 100k / 50k, dừng đúng offset của mức). Trigger 10 s, dedup `dropDuplicates(idempotency_key)` với state RocksDB | throughput, consumer lag theo batch, thời lượng batch p50 / p95 / p99 và các thành phần của nó |
| S2a raw → bronze (Spark) | `jobs/load_bronze_bench.py`: chạy đúng file `b_bronze/load_bronze_*_snapshot.py` đã deploy, chỉ đổi URL db | thời gian, dòng/s, CPU, RAM |
| S2b raw → bronze (SQL) | `b_bronze/sql/load_bronze_*.sql`, 3 lần, lấy median | như trên + **parity**: nội dung bronze của Spark và SQL phải giống hệt |
| S3 silver | 5 loader `c_silver/load_silver_*.sql` + `entity_resolution/load_silver_name_alias.sql` | theo từng file: thời gian, dòng đọc / ghi, RAM đỉnh, CPU, spill |
| S4 gold | `gold_ddl.sql` + `d_gold/01..11` | như S3 |
| S5 mart | `mart_ddl.sql` + `e_mart/01..08` | như S3 |
| S6 dashboard | 43 truy vấn của dashboard Streamlit × 3 lần, bỏ cache | latency p50 / p95 từng truy vấn |

### Định nghĩa số đo

- **Throughput** = số dòng đầu vào của stage / thời gian stage.
  - Đầu vào của S1 là message thuộc mức. Đầu vào của S2 là dòng raw. Đầu vào của S3–S5 là dòng bronze snapshot sản phẩm.
  - Thời gian của S1 tính từ lúc job bắt đầu đọc tới khi lag của mức về 0, nên gồm cả thời gian khởi động Spark. Ở mức nhỏ, phần khởi động chiếm phần lớn.
- **Consumer lag** = Σ theo partition của (offset kết thúc của mức − offset đã xử lý), đo sau mỗi micro-batch.
- **Processing latency** = `triggerExecution` của mỗi micro-batch. Phần lớn nằm ở `addBatch`, gồm parse JSON, dedup theo state và ghi JDBC vào ClickHouse.
- **Câu SQL**: mọi câu đều gắn `log_comment = bench|lượt|mức|stage|file`. Số đo lấy từ `system.query_log` / `part_log` ngay sau mỗi stage.
- **Tài nguyên**: `docker stats` mỗi khoảng 5 s cho từng container, kèm RAM trống của Windows.

## 2. Môi trường

| Thành phần | Cấu hình |
|---|---|
| Máy | Windows 11, RAM 16 GB, Docker Desktop (WSL2, VM 8 GB), dữ liệu trên ổ E: |
| Kafka | `apache/kafka:4.4.0-rc4`, 1 broker KRaft, 1 core / 1g, heap 512m (`docker/kafka-heap.override.yml`) |
| Spark | 4.2.0 standalone: 1 master + **2 worker**, mỗi node 1 core / 1g. Driver và executor 500m. Checkpoint dùng chung qua bind mount |
| ClickHouse | 26.7, 2 core / 3g. Ngưỡng spill của benchmark 300 MB |
| Dashboard | Streamlit `streamlit_dashboard`, chỉ bật trong stage S6 |

## 3. Cách chạy lại

```bash
bash benchmark/scripts/00_setup.sh            # build bench-tools, kiểm tra container, mount, md5 job, RAM, đĩa
bash benchmark/scripts/10_generate.sh         # sinh 10M snapshot (chạy 1 lần, tất định)
bash benchmark/scripts/20_load_kafka.sh       # nạp Kafka 1 lần, ra data/kafka_levels.json
bash benchmark/scripts/31_run_all.sh          # 5 mức, mỗi stage xong ghi DONE nên chạy tiếp được
bash benchmark/scripts/40_idempotency_test.sh # kiểm thử crash + đọc lại (mức 1M, DB bench_idem)
bash benchmark/scripts/50_report.sh           # số đo -> biểu đồ -> README từng mức + phần so sánh dưới đây
bash benchmark/scripts/status.sh              # xem stage nào đã xong
```

Chạy một mức hoặc một stage: `RUN=r1 bash benchmark/scripts/30_run_level.sh 3M raw bronze_sql`. Thêm `FORCE=1` để chạy lại stage đã có `DONE`.

## 4. Kết quả so sánh

<!-- auto:start -->
_Đoạn này sinh tự động bởi `scripts/py/render_report.py --index`._

### Thời gian từng bước (giây)

Cột *s / 1 triệu message* = hệ số góc hồi quy tuyến tính thời gian theo số message sản phẩm của mức; R² gần 1 = tăng tuyến tính.

| Bước | 1M | 3M | 5M | 7M | 10M | s / 1 triệu message | R² |
|---|---:|---:|---:|---:|---:|---:|---:|
| S1 Kafka → raw: sản phẩm (Spark) | 165,3 | 511,0 | 736,8 | 1.082,4 | 1.568,9 | 154,0 | 0,997 |
| S1 Kafka → raw: review (Spark) | 38,2 | 57,8 | 85,5 | 111,6 | 147,7 | 12,4 | 0,998 |
| S2a raw → bronze (Spark) | 343,4 | 769,3 | 1.179,4 | 1.636,8 | 2.313,5 | 218,9 | 1,000 |
| S2b raw → bronze (SQL, 1 lần) | 12,4 | 32,7 | 55,0 | 77,6 | 111,6 | 11,1 | 1,000 |
| S3 silver | 14,9 | 29,2 | 44,9 | 68,0 | 96,6 | 9,2 | 0,993 |
| S4 gold | 24,4 | 56,1 | 99,8 | 135,6 | 186,9 | 18,4 | 0,998 |
| S5 mart | 18,8 | 29,7 | 66,3 | 85,0 | 140,2 | 13,7 | 0,975 |

### Throughput (dòng đầu vào / giây)

| Bước | 1M | 3M | 5M | 7M | 10M |
|---|---:|---:|---:|---:|---:|
| S1 Kafka → raw: sản phẩm (Spark) | 6.050 | 5.870 | 6.786 | 6.467 | 6.374 |
| S1 Kafka → raw: review (Spark) | 1.465 | 3.119 | 3.462 | 3.832 | 4.349 |
| S2a raw → bronze (Spark) | 3.059 | 4.110 | 4.460 | 4.504 | 4.554 |
| S2b raw → bronze (SQL, 1 lần) | 84.791 | 96.728 | 95.567 | 94.983 | 94.411 |
| S3 silver | 66.737 | 102.373 | 110.701 | 102.490 | 103.005 |
| S4 gold | 40.773 | 53.237 | 49.830 | 51.366 | 53.223 |
| S5 mart | 52.794 | 100.417 | 75.017 | 81.900 | 70.948 |

![cmp_seconds_vs_size](comparison/charts/cmp_seconds_vs_size.png)

![cmp_throughput](comparison/charts/cmp_throughput.png)

![cmp_end_to_end](comparison/charts/cmp_end_to_end.png)

![cmp_lag](comparison/charts/cmp_lag.png)

![cmp_batch_latency](comparison/charts/cmp_batch_latency.png)

![cmp_bronze_spark_sql](comparison/charts/cmp_bronze_spark_sql.png)

![cmp_memory_spill](comparison/charts/cmp_memory_spill.png)

![cmp_serve_latency](comparison/charts/cmp_serve_latency.png)

Chi tiết từng mức: [1M](level_1M/README.md) · [3M](level_3M/README.md) · [5M](level_5M/README.md) · [7M](level_7M/README.md) · [10M](level_10M/README.md)

<!-- auto:end -->

## 5. Nhận xét

<!-- nhận xét:start -->
Lượt đo `r1`, ngày 29/11/2026, chạy liền từ 08:12 tới 12:04.

### 5.1 Khả năng mở rộng: mọi bước tăng tuyến tính

- Từ 1M tới 10M, thời gian của mọi bước tăng tuyến tính theo số message, R² từ 0,975 trở lên. Trên cấu hình này không bước nào bị "gãy", tức là chậm vọt lên khi dữ liệu lớn hơn.
- Chi phí cho mỗi 1 triệu message: Kafka → raw **154 s**, bronze Spark **219 s**, bronze SQL **11 s**, silver 9 s, gold 18 s, mart 14 s.
- Throughput ổn định từ mức 3M trở lên. Ở 1M throughput thấp hơn vì chi phí cố định chiếm tỉ trọng lớn: khởi động JVM, tải package Spark, khởi động `clickhouse-client`, chạy DDL.
  - Ví dụ: Kafka → raw review đạt 1.465 msg/s ở 1M, 4.349 msg/s ở 10M.
  - silver đạt 67k dòng/s ở 1M, khoảng 103k dòng/s từ 3M trở lên.

### 5.2 Nút thắt: Kafka → raw

- Bước này chiếm **76 %** thời gian end-to-end ở mức 10M: 28,6 trên 37,5 phút.
- Throughput đứng yên ở khoảng 5,9–6,8k msg/s ở mọi mức, nên đây là giới hạn của job chứ không phải của lượng dữ liệu.
  - 96 % thời gian mỗi batch nằm ở `addBatch`: parse JSON, dedup theo state RocksDB và ghi JDBC.
  - Lag giảm theo đường thẳng: job không chậm dần khi state dedup lớn lên. 9,95 triệu khóa chỉ chiếm 51 MiB RAM vì RocksDB giữ state trên đĩa.
- Một batch 100k message mất p50 khoảng 14 s, lâu hơn trigger 10 s, nên khi còn backlog job luôn chạy hết công suất.
  - p95 / p99 giảm dần theo mức vì batch đầu tiên (gồm khởi động JDBC và RocksDB) bị pha loãng giữa nhiều batch hơn.
- Ý nghĩa vận hành: job chịu được khoảng 6k msg/s, tức khoảng 500 triệu message mỗi ngày, cao hơn rất nhiều so với tốc độ crawler thật. Một backlog 10M message (ví dụ khi job dừng lâu) cần khoảng 26 phút để xả hết.
- Cả 2 worker đều làm việc ở bước này, CPU trung bình 48–60 % mỗi worker, vì topic có 3 partition.

### 5.3 raw → bronze: SQL nhanh hơn Spark khoảng 20 lần

- Ở mọi mức, loader SQL nhanh hơn job Spark **21–24 lần** với sản phẩm. Với review là 22–68 lần; ở mức nhỏ khoảng cách lớn hơn vì Spark tốn thời gian khởi động.
- Kết quả hai bên giống hệt nhau: PARITY OK ở cả 5 mức.
- Nguyên nhân:
  - job Spark đọc raw qua JDBC với **1 partition**, nên chỉ 1 executor làm việc; worker còn lại gần như rảnh, CPU 3–12 %;
  - 10 triệu dòng phải đi qua JDBC theo cả hai chiều;
  - loader SQL chạy ngay trong ClickHouse (2 core) và không phải di chuyển dữ liệu.
- Kết quả này lặp lại phép đo tài nguyên ngày 17/11 (`b_bronze/BRONZE_SPARK_RESOURCE_TEST.md`) ở quy mô lớn hơn.
- Nếu dùng bronze Spark thay cho SQL, end-to-end ở 10M tăng từ 37,5 lên khoảng 74 phút.

### 5.3b Thử tăng tốc hai loader Spark (lượt o1)

Mục 5.2 và 5.3 chỉ ra phần lớn thời gian của hai job Spark là chờ I/O và chạy một luồng, không phải thiếu RAM. Lượt o1 thử 5 cách, mỗi cách là một cờ mới trong job benchmark (loader thật trong `src/python/ETL` không đổi):
1. bronze: JDBC `batchsize` 20.000 (50.000 làm executor 500m hết heap: driver JDBC dựng cả batch thành một chuỗi SQL);
2. bronze: đọc 2 partition bằng `predicates`;
3. raw: `maxOffsetsPerTrigger` lớn gấp 3;
4. raw: RocksDB changelog checkpointing;
5. raw: bỏ dedup trong stream, để bronze loại trùng.

Cách chạy: `bash scripts/33_run_opt_all.sh` (DB riêng `bench_opt`). Kết quả đầy đủ, chi phí từng phần và kiểm tra đúng đắn nằm ở **mục 7 cuối README của từng mức**; mức 1M có thêm phần tách tác động từng cách.

<!-- opt-index:start -->
_Sinh tự động bởi `scripts/py/render_report.py --opt-index`. Ô = giây r1 → giây sau tối ưu (×nhanh hơn)._

| Bước | Cấu hình | 1M | 3M | 5M | 7M | 10M |
|---|---|---:|---:|---:|---:|---:|
| Kafka → raw sản phẩm | RA: cách 3 + 4: 300k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 165 → 164 (×1,01) | 511 → 435 (×1,18) | 737 → 764 (×0,96) | 1.082 → 1.028 (×1,05) | 1.569 → 1.625 (×0,97) |
| Kafka → raw sản phẩm | RB: cách 3 + 5: 300k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 165 → 124 (×1,34) | 511 → 319 (×1,60) | 737 → 490 (×1,50) | 1.082 → 701 (×1,54) | 1.569 → 990 (×1,59) |
| Kafka → raw review | RA: cách 3 + 4: 150k/batch, dedup RocksDB, changelog, INSERT ≤ 25k dòng | 38 → 44 (×0,86) | 58 → 74 (×0,78) | 85 → 68 (×1,26) | 112 → 76 (×1,47) | 148 → 96 (×1,54) |
| Kafka → raw review | RB: cách 3 + 5: 150k/batch, không dedup, minPartitions 6, INSERT ≤ 25k dòng | 38 → 40 (×0,97) | 58 → 49 (×1,18) | 85 → 59 (×1,46) | 112 → 71 (×1,56) | 148 → 85 (×1,75) |
| raw → bronze Spark sản phẩm | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 275 → 154 (×1,79) | 686 → 382 (×1,79) | 1.092 → 618 (×1,77) | 1.531 → 833 (×1,84) | 2.190 → 1.586 (×1,38) |
| raw → bronze Spark review | B12: cách 1 + 2: batchsize 20000, 2 partition đọc | 68 → 65 (×1,05) | 83 → 75 (×1,10) | 87 → 86 (×1,01) | 106 → 89 (×1,19) | 124 → 106 (×1,17) |

Chi tiết, chi phí từng phần và kiểm tra đúng đắn: mục 7 cuối README từng mức — [1M](level_1M/README.md) · [3M](level_3M/README.md) · [5M](level_5M/README.md) · [7M](level_7M/README.md) · [10M](level_10M/README.md)

<!-- opt-index:end -->

**Kết luận lượt o1 (02/12).** Mọi biến thể đều cho kết quả đúng: raw đủ đúng tập `idempotency_key` của r1, bronze trùng r1 từng dòng sau khi bỏ dòng lặp.
- **B12 (cách 1 + 2) cho bronze ổn định nhất: ×1,77–1,84 từ 1M đến 7M.**
  - Lý do chính là số INSERT chia khoảng 20, kéo theo số merge của ClickHouse cũng chia khoảng 20 (7M: 1.424 → 66 merge). Thêm vào đó là 2 task chạy song song; ở 1M, B1 = ×1,41 và B2 = ×1,33.
  - Ở 10M đo được ×1,38, vì một task phải chạy lại sau INSERT lỗi. Lượt sạch ước khoảng ×1,8.
  - Cái giá: heap worker khoảng 800–890 MB, vì driver JDBC dựng cả batch thành một chuỗi SQL; INSERT 50k dòng thì OOM. ClickHouse tốn bộ nhớ gấp đôi khi đọc, vì mỗi partition chạy lại cả câu dedup.
- **RB (cách 3 + 5) cho raw nhanh nhất: ×1,50–1,60 so với r1 từ 3M trở lên, ×1,93 so với lượt chạy lại r1 cùng ngày ở 10M.**
  - Bỏ dedup trong stream là bỏ cả shuffle lẫn state store.
  - Đổi lại, raw giữ bản Kafka gửi lặp (khoảng 0,5 %) và bronze phải loại trùng. Bronze vốn đã làm việc này theo `idempotency_key`.
  - `minPartitions` 6 không giúp gì (xem phần tách tác động ở 1M).
- **RA (cách 3 + 4) chỉ ×0,96–1,18 so với r1, ×1,18 so với cùng ngày ở 10M.**
  - Changelog làm đúng việc của nó: ở 10M, commit RocksDB 550 → 34 s và checkpoint 8,1 → 1,7 GB.
  - Phần còn lại của chi phí là chính shuffle + dedup. Batch 300k còn đẩy RAM worker chạm giới hạn 1 GB.
  - Với luồng nhỏ (review ≤ 3M), batch lớn còn chậm hơn r1: batch đầu gánh cả phần khởi động, batch cuối đọc dư.
- **Độ lệch giữa hai ngày đo không nhỏ.** Cùng cấu hình r1, hôm nay chậm hơn 29/11 từ 15–37 % (1M) và 22 % (10M). Vì vậy cột *nhanh hơn r1* đánh giá thấp mọi biến thể; cột *so với cùng ngày* (1M, 10M) đáng tin hơn.
- **ClickHouse lỗi INSERT tạm thời trên bind mount Windows.** Lỗi là `in rename: Permission denied`; xuất hiện từ 01/12 (29/11: 0 / 28.842 INSERT), và nhiều nhất 12 lỗi / job ở 10M.
  - Mỗi lỗi làm Spark chạy lại cả task, nên các INSERT đã xong bị gửi lại thành dòng lặp. Ghi JDBC là at-least-once.
  - Kiểm tra theo khóa cho thấy nội dung vẫn đúng.
  - Task càng lớn thì lần chạy lại càng đắt: task raw mất vài giây, task bronze 10M mất 8–19 phút. Đây thêm một lý do để loader thật giữ task nhỏ và sink idempotent.
- Lượt o1 chỉ đổi các job benchmark (`benchmark/jobs/`); loader thật trong `src/python/ETL` giữ nguyên. Nếu áp dụng vào loader thật:
  - với bronze, đặt `batchsize` khoảng 20.000 và chia 2 partition, đẩy điều kiện partition vào trong câu dedup;
  - với raw, cân nhắc bỏ dedup trong stream, vì bronze vẫn loại trùng theo `idempotency_key`;
  - hoặc ít nhất bật changelog.

### 5.4 Silver → gold → mart (SQL trong ClickHouse)

- Throughput: silver khoảng 100k dòng/s, gold khoảng 52k dòng/s, mart 70–100k dòng/s.
- **Loader nặng nhất là gold `08_load_gold_fact_product_daily`.** Ở mức 10M nó chạy 111 s, RAM đỉnh 2,56 GB, spill 8,8 GB.
  - RAM đỉnh tăng từ 0,9 GB (1M) lên 2,56 GB (10M), sát giới hạn 3 GB của container ClickHouse.
  - Vì vậy đây là chỗ sẽ gãy đầu tiên nếu dữ liệu tăng thêm. Hướng xử lý: chia loader theo khoảng ngày / partition, hoặc tăng RAM.
- Spill tăng tuyến tính và khá lớn: gold spill tổng khoảng 11 GB ở 10M, do benchmark đặt ngưỡng spill 300 MB. ClickHouse ghi spill lên bind mount trên ổ E:, nên file vhdx không phình ra.
- mart có R² thấp nhất (0,975) vì `07_load_mart_sale_event_product` phụ thuộc số ngày sale nằm trong mức, không chỉ số dòng.
  - Mức 1M–3M chỉ có 9.9, mức 5M–7M có thêm 10.10, mức 10M có đủ 4 sự kiện.
  - Thời gian của loader này vì thế tăng từ 5,6 s lên 103 s.

### 5.5 Dashboard: latency không phụ thuộc kích thước dữ liệu

- Ở mọi mức: p50 46–56 ms, p95 160–176 ms, truy vấn chậm nhất dưới 0,61 s.
- Lý do: mart đã tổng hợp sẵn theo ngày / danh mục / seller, nên ở mức 10M mỗi bảng mart có dưới 0,5 triệu dòng.
- Smoke test trên `bench_warehouse` mức 10M: 43/43 truy vấn và 6/6 trang không lỗi, sau khi sửa lỗi [4.4] (xem mục 5.7).
- Không lỗi chưa có nghĩa là hiển thị đúng. Lúc đo, cờ `is_reliable_day` loại tới 73/88 ngày, nên các biểu đồ theo ngày bị thưa.
  - Đã sửa ngày 29/11 (mục 5.7) và nạp lại mart: còn loại 2/88 ngày.
  - Ở khoảng mặc định, [1.2] đủ 16/16 ngày và [1.6] đủ 7/7 thứ.
  - Latency đo ở trên là trước khi sửa. Cờ chỉ đổi số dòng được lọc, không đổi cách truy vấn.

### 5.6 Tính đúng

- **raw:** ở mọi mức, số dòng bằng số khóa idempotency khác nhau. 0,5 % bản gửi lặp của producer bị loại ngay trong stream.
- **bronze:** bản Spark và bản SQL giống hệt nhau ở mọi mức.
- **Idempotency** (mức 1M, chi tiết ở [`idempotency/RESULT.md`](idempotency/RESULT.md)):
  - crash giữa batch rồi chạy lại làm raw có thêm khoảng 99k bản trùng; đọc lại 100k offset cũng thêm khoảng 99k bản trùng;
  - bronze vẫn **0 bản trùng**.
  - Kết luận: dedup bằng state Spark chỉ có hiệu lực trong một checkpoint. Bronze mới là lớp bảo đảm mỗi nội dung chỉ được ghi một lần.
- **Mẫu cài sẵn trong dữ liệu hiện ra đúng ở `mart_kpi_daily`** (mức 10M):
  - ngày sale bán gấp 3,7–5,4 lần ngày thường;
  - ngày sau sale vẫn gấp 2,2–3,0 lần, vì doanh số được ghi vào ngày crawl kế tiếp;
  - 3 ngày trước sale còn 0,91–0,96 lần (trừ 9.9, quá gần đầu kỳ nên nền chưa ổn);
  - cuối tuần cao hơn ngày thường: T7 1,16, CN 1,03, T2–T6 0,94–0,98.
  - Bộ sinh đặt T2–T6 là 0,95–1,01 và T7–CN là 1,06–1,07. Biên độ đo được bị lệch vì khoảng crawl thích ứng kéo dài tới 96 giờ, làm doanh số dồn sang ngày crawl kế tiếp.

### 5.7 DQ ở mức 10M và các phát hiện

`run_dq.sh all` chạy 276 check trong 233 s: **217 PASS, 13 WARN, 15 FAIL**. Báo cáo đầy đủ nằm ở `level_10M/dq/`.

- **FAIL do đặc tính của dữ liệu giả lập.** Các đặc tính này được cài có chủ đích, theo đúng tỉ lệ đo từ dữ liệu thật:
  - brand rỗng 32,6 % (R03, B05, G02b);
  - seller chập chờn 5,8 % (B08e);
  - biến thể tên seller chưa được gộp (B06d);
  - review lệch cột 0,99 % (R05, 2 check);
  - 36,6 % số ngày không có lần crawl nào (G06e), do khoảng crawl thích ứng kéo dài tới 96 giờ.
- **FAIL do benchmark nạp dữ liệu quá khứ:** độ trễ từ lúc crawl tới lúc vào ClickHouse có p95 khoảng 85 ngày (R06e, 2 check).
- **FAIL thật của tầng silver.** Tầng này đang làm dở; benchmark chỉ làm các lỗi này lộ ra.
  - `silver_product`: 5.865 sản phẩm (3,9 %) có 2 version `is_current` (S02a).
    - Bước đóng version cũ trong `load_silver_product.sql` đang bị comment.
    - Vì vậy khi một lần nạp chứa nhiều version của cùng sản phẩm (đổi tên hoặc đổi bảo hành), không version nào bị đóng.
  - `silver_brand` có 2 SK trùng, `silver_seller` có 20 SK trùng (S01, S04d). Nguyên nhân: `rank() … ORDER BY observed_at` cho kết quả hòa khi nhiều cách viết tên có cùng `observed_at`. *(Đã sửa 2026-12-01: các loader dimension chuyển sang `row_number()`, xem `src/sql_script/clickhouse/data_quality/README.md`. Số liệu ở đây là của lần benchmark cũ.)*
  - Gold tự tạo lại khóa từ bronze nên không bị ảnh hưởng.
- **Dashboard [4.4]** báo lỗi `int('Black Friday')`.
  - Nguyên nhân: code sắp xếp tên sự kiện bằng cách tách theo dạng "D.M". Dữ liệu thật chưa có Black Friday, nên trước đây lỗi chưa lộ ra.
  - Đã sửa `src/python/dashboard/views/4_pricing_promotion.py` để sắp xếp theo `event_date`, giống bộ chọn sự kiện.
- **Mart `is_reliable_day` loại nhầm 73/88 ngày**, kể cả ngày sale 9.9 và 10.10. **Đã sửa ngày 29/11/2026** (chi tiết ở `src/python/ETL/e_mart/MART_LAYER.md` mục 9b).
  - Quy tắc lúc đo (`e_mart/01`): một ngày là tin cậy khi `products_observed ≥ 0,9 × max(products_observed) OVER ()`. Cực đại này lấy trên **cả kỳ**.
  - Ngày đầu kỳ 1/9 crawler crawl dồn toàn bộ danh sách: 107k sản phẩm, trong khi ngày thường chỉ 88–97k vì lịch crawl thích ứng 12–96 giờ và số sản phẩm tăng dần. Ngưỡng vì vậy thành 96,5k, cao hơn hầu hết các ngày.
  - Hậu quả trên dashboard:
    - [1.2] chỉ còn 9/16 ngày trong khoảng mặc định;
    - [1.6] chỉ có 5/7 thứ;
    - KPI tính trên 15 ngày.
  - DB thật chưa bị (3/37 ngày), vì dữ liệu test cũ crawl đều mọi sản phẩm mỗi ngày.
  - Cách sửa: so với **trung vị 7 ngày có dữ liệu liền trước** (`products_observed ≥ 0,8 × median`) thay vì cực đại của cả kỳ.
  - Kết quả sau khi nạp lại cả 8 mart:
    - `bench_warehouse` 10M: 86/88 ngày tin cậy, chỉ loại 01/9 (độ phủ số bán 0 %) và 02/9 (78 %). Cả 4 ngày sale đều được giữ.
    - DB thật: không đổi, vẫn loại 07/10, 08/10, 12/11.
    - Smoke test 43/43 truy vấn, 6/6 trang không lỗi trên cả hai DB.
  - Ngưỡng 0,9 × trung vị vẫn loại nhầm 04–07/9 (84–89 % trung vị, do lịch crawl giãn ra sau ngày đầu), nên chọn 0,8.
- **Doanh thu ước tính có đỉnh giả vào ngày thường**: 10/9 (15,4 tỉ, cao hơn chính ngày 9.9), 17/10 và 28/9.
  - Nguyên nhân: "đã bán" ≥ 1.000 được hiển thị đã làm tròn (`4k` → `5k`), và gold `08` tính bước nhảy đó thành 1.000 đơn trong một ngày.
  - Ví dụ: sản phẩm 3024048 giá 9,46 triệu ₫ chiếm 61,5 % doanh thu của cả sàn ngày 10/9.
  - Đây là giới hạn của cách ước lượng từ bộ đếm đã làm tròn, và cũng sẽ xảy ra với dữ liệu Tiki thật.
  - Hướng xử lý: rải bước nhảy `Nk` đều trên các ngày kể từ lần nhảy trước, hoặc giới hạn trên của đơn/ngày.
- **Lọc danh mục "Nhà Sách Tiki" (32 % snapshot) thì [2.3], [2.5], [5.6] trống.** Sách không có brand: 100 % trong dữ liệu giả lập, 87 % trong seed Tiki thật. Đây là đặc điểm của dữ liệu, không phải lỗi; nó cũng là nguồn chính của FAIL "brand rỗng 32,6 %".

### 5.8 Giới hạn của phép đo

- Mỗi mức chỉ đo một lượt; riêng bronze SQL lấy median của 3 lần.
- Laptop vẫn chạy các ứng dụng khác trong lúc đo; RAM trống thấp nhất 1,75 GB. Vì vậy số đo có nhiễu khoảng 5–10 %, ví dụ throughput raw ở 3M thấp hơn ở 1M.
- Mỗi mức chạy lại từ bảng rỗng, tức là đo kiểu nạp bù (backfill). Benchmark không đo chế độ streaming liên tục trong lúc crawler đang đẩy dữ liệu.
- Message giả lập khoảng 1,2 KB, trong khi message thật khoảng 13 KB (phần lớn là `additionalInfo`). Với message thật, throughput của Kafka → raw có thể thấp hơn.
<!-- nhận xét:end -->
