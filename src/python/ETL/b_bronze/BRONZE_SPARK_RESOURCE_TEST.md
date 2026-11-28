# Job Spark bronze product: thêm RAM, thêm worker thì có hết spill và nhanh hơn không? So với SQL

Ngày đo: 17/11/2026.

Dữ liệu: `raw_product_snapshot` gồm 10.050.000 dòng (81 part), loại trùng còn 10.000.000 dòng bronze. Đây là bộ dữ liệu test tổng hợp, giống lần đo ngày 15/11 (`docs/DISK_USAGE_REPORT.md`) và 16/11 (`BRONZE_SQL_PERFORMANCE.md`).

Số liệu thô nằm ở [`spark_bench/results/`](spark_bench/results/). Bảng gộp là [`summary.csv`](spark_bench/results/summary.csv).

| Mã  | Nội dung | Nguồn |
|------|----------|--------|
| A | dropDuplicates (bản cũ) | bản đang deploy trong container. Nếu bản đó không còn là bản cũ thì lấy git show 252db41:… |
| B1 | RAW_DEDUP_QUERY theo cityHash64 | git show HEAD:src/python/ETL/b_bronze/load_bronze_product_snapshot.py |
| B2 | RAW_DEDUP_QUERY so chuỗi idempotency_key | file local hiện tại (chưa commit) |
| C | B1, đọc JDBC thành 2 partition bằng predicates (cityHash64(url_id) % 2 = 0/1) | sinh bằng script patch |

Vì sao C vẫn đúng: bản trùng có cùng url_id, nên mỗi nhóm trùng nằm gọn trong 1 partition.

Ma trận chạy (mỗi lần chỉ chạy 1 job, các container Spark khác tắt)

| Cấu hình | Lần chạy | Mục đích |
|----------|----------|----------|
| M: 1w × 3 GB | A-M, B1-M, B2-M | RAM nhiều hơn có hết spill không; B1 so với B2 |
| P: 2w × 1,5 GB | A-P, C-P | stage sau shuffle của A và đọc song song của C có tận dụng worker 2 không |
| P | B1-P chạy thăm dò khoảng 5 phút rồi dừng | chứng minh B chỉ có 1 task nên worker 2 ngồi không (xem qua REST API :4040) |
| chỉ ClickHouse | SQL loader × 3 (RUN_ID=… RUNS=3 STAGES="loader_mt" run_bench.sh) | đo lại SQL cùng ngày, cùng trạng thái máy |
| (mốc 15/11) | A/B 1w × 500m | lấy từ docs/DISK_USAGE_REPORT.md mục 4 |

Ước tính thời gian: 5 lần chạy Spark, mỗi lần 30–48 phút, cộng SQL và chuẩn bị, tổng khoảng 4–4,5 giờ. Bạn tự đặt chế độ sleep thành Never trước khi bắt đầu.

## 1. Kết luận nhanh

| Câu hỏi | Trả lời ngắn | Bằng chứng |
|---|---|---|
| **Tăng RAM thì job còn spill không?** | **Job cũ (`dropDuplicates`) vẫn spill** ở mọi mức RAM đã thử. Thêm RAM chỉ làm số lần spill ít đi (87 → 23 → 9 lần), còn tổng lượng spill gần như không đổi: khoảng 9 GB tính theo kích thước trong bộ nhớ, 3,2–3,3 GB file trên đĩa. Riêng stage sau shuffle thì hết spill từ executor 1g trở lên. **Job mới (B1/B2/C) không spill ở bất kỳ mức RAM nào.** | Mục 3.2 |
| **Tăng RAM thì có nhanh hơn không?** | **Không.** Cùng ngày, cùng job B1: executor 500m ghi 4.516 dòng/s, executor 2g ghi 4.638 dòng/s. Hai số chỉ chênh 2,6%, nằm trong sai số đo. Executor của job mới chỉ dùng tối đa khoảng 160 MiB heap, nên RAM thêm không được dùng tới. | Mục 3.3 |
| **2 worker thì có nhanh hơn không?** | **Chỉ khi job có từ 2 partition trở lên.** <br>• Job B hiện tại đọc JDBC trong 1 partition, nên worker 2 không nhận task nào (đã chụp trạng thái qua REST API để xác nhận). <br>• Đọc thành 2 partition (biến thể C): **1.640 s so với 2.253 s, nhanh hơn 27%**, tức tốc độ gấp 1,43 lần chứ không phải gấp 2. <br>• Job cũ A: stage sau shuffle có 67 task, chạy trên 2 worker nhanh gấp 1,46 lần. Stage đọc vẫn chỉ có 1 task. | Mục 3.4 |
| **Vì sao 2 worker không nhanh gấp đôi?** | Cả cụm chạy trên 1 laptop (4 nhân vật lý). CPU cần cho mỗi dòng tăng khoảng 40% khi 2 executor chạy cùng lúc. ClickHouse (2 core) phải nhận 2 luồng INSERT và merge 10.000 part nhỏ: thời gian mỗi lệnh INSERT tăng từ 68 ms lên 96–103 ms. | Mục 3.4 |
| **So với SQL?** | Loader SQL mất **133,6 s** (median 3 lần, đo cùng ngày), cho kết quả giống hệt. Như vậy nhanh hơn bản Spark nhanh nhất (C, 2 worker) **12×** và nhanh hơn B1 1 worker **17×**. Loader SQL tốn khoảng 151 s CPU, còn Spark tốn ≥ 1.600 s CPU. | Mục 3.6 |

**Khuyến nghị:**
1. **Không cần tăng RAM** cho job bronze: executor 500m là đủ cho job mới.
2. Nếu vẫn dùng Spark thì dùng **B1** (bản `cityHash64`, đã commit). Để tận dụng nhiều worker, thêm `predicates` để đọc song song (cách của C).
3. Nếu muốn nhanh thật sự thì **dùng loader SQL** (`sql/load_bronze_product_snapshot.sql`).
4. **Không quay lại `dropDuplicates`** trên một key gần như duy nhất. Thêm RAM không chữa được việc này (mục 3.2).
5. **Không dùng bản B2** (so chuỗi `idempotency_key`, bản local chưa commit). Spark không chậm hơn, nhưng ClickHouse tốn RAM gấp 3 lần và spill 2,4 GB mỗi lần chạy (mục 3.5).

## 2. Thiết lập thử nghiệm

### 2.1 Vì sao không đo đúng "2 worker × 3 GB"

Lúc bắt đầu, Windows có 15,7 GB RAM nhưng chỉ còn **3,0 GB trống**. VS Code (20 tiến trình, khoảng 4,4 GB), Edge và vài phiên Claude khác chiếm phần lớn. Docker VM có trần 8 GB.

Job cũ chạy trên 2 worker × 3 GB cần khoảng 6–7 GB trong VM. Bạn chọn không tắt ứng dụng, nên tôi **tách ra hai cấu hình nhỏ hơn và chạy riêng từng cái**:
- **M**: đo tác động của RAM.
- **P**: đo tác động của số worker.

| Cấu hình | Worker | Container worker | `--memory` của worker | Executor | Bộ nhớ hợp nhất của executor* |
|---|---|---|---|---|---|
| Mốc (15/11 và đối chứng hôm nay) | 1 | 1 GB | 1g | 500m | **≈ 110 MiB** |
| **M**: RAM | 1 | **3 GB** | 2560m | **2g** | **≈ 1.008 MiB** (đọc từ Spark UI) |
| **P**: song song | **2** | **1,5 GB** mỗi worker | 1408m | **1g** | **≈ 434 MiB** mỗi executor |

\* Bộ nhớ hợp nhất (execution + storage) của Spark = (heap − 300 MiB) × `spark.memory.fraction` 0,6. Một task được dùng tối đa từng ấy để sort hoặc hash trước khi phải spill.

- Mỗi worker có 1 core. Driver chạy ở `spark_master` với 500m, giống lệnh trong `COMMAND_NOTE.txt`.
- ClickHouse giữ nguyên: 2 core, 3 GB, config `zz-low-disk.xml`.
- Cấu hình worker được ghi đè bằng file compose override ([`compose.1w-3g.yml`](spark_bench/compose.1w-3g.yml), [`compose.2w-1g5.yml`](spark_bench/compose.2w-1g5.yml)) và áp bằng `docker compose … up -d --no-deps`. `docker-compose.yml` không bị sửa.

### 2.2 Bốn biến thể job

Tất cả do [`make_variants.py`](spark_bench/make_variants.py) tạo ra, lưu ở `spark_bench/variants/`. Chúng chỉ khác bản gốc ở bảng đích: ghi vào bảng nháp `bronze_product_snapshot__sparkbench`, không đụng bronze thật.

| Mã | Loại trùng | Đọc JDBC | Nguồn |
|---|---|---|---|
| **A** | `dropDuplicates(["idempotency_key"])` trong Spark (job cũ) | 1 partition | bản **đang deploy** trong `spark_master` |
| **B1** | `RAW_DEDUP_QUERY` trong ClickHouse, tìm key trùng bằng `cityHash64` | 1 partition | bản **đã commit** (`git show HEAD`) |
| **B2** | `RAW_DEDUP_QUERY` so **chuỗi** `idempotency_key` | 1 partition | bản **local chưa commit** |
| **C** | như B1 | **2 partition**: `predicates = cityHash64(url_id) % 2 = 0 / 1` | B1 + sửa khối đọc |

Vì sao C vẫn đúng: bản trùng có cùng `url_id`, vì `idempotency_key = sha2(url_id ‖ observed_at)`. Mỗi nhóm trùng vì thế nằm gọn trong 1 partition. Trước khi chạy, tôi đã thử trên ClickHouse: 4.968.000 + 5.032.000 = 10.000.000 dòng, không key nào bị lặp.

### 2.3 Cách đo

| Thứ đo | Nguồn |
|---|---|
| Tổng thời gian | wrapper trong container ghi `start_epoch` / `end_epoch` / `exit_code` ([`measure_spark.sh`](spark_bench/measure_spark.sh)). `spark-submit` chạy tách rời (`docker exec -d`), nên shell đo có bị dừng thì job vẫn chạy và vẫn có số |
| Theo stage: số task, executor chạy task, thời gian, CPU, GC, spill (bộ nhớ / đĩa), shuffle; đỉnh heap / execution memory / RSS của executor | **Event log Spark** (`spark.eventLog.enabled`, `logStageExecutorMetrics`, `processTreeMetrics`), tóm tắt bằng [`parse_eventlog.py`](spark_bench/parse_eventlog.py) |
| Số lần spill và kích thước mỗi lần | log executor (`UnsafeExternalSorter … spilling sort data of …`) |
| Phía ClickHouse: SELECT / INSERT (thời gian, CPU, RAM, spill), part mới, merge | `system.query_log`, `system.part_log`, lọc theo user-agent JDBC của Spark ([`ch_side.sql`](spark_bench/ch_side.sql)) |
| Tốc độ ghi theo thời gian (dùng cho các lần chạy bị dừng giữa chừng) | `part_log`: số dòng đã ghi tại giây thứ t ([`insert_rate_by_time.tsv`](spark_bench/results/insert_rate_by_time.tsv)) |
| RAM từng container, RAM trống của Windows, thư mục spill của worker, kích thước vhdx | lấy mẫu mỗi 30 s (`samples.csv`) |
| Kết quả đúng | `docs/disk_usage/fingerprint.sql`: số dòng, số key, `content_hash` phải bằng bronze ngày 14/11 (`9980225000634678051`) |

Chốt bảo vệ máy: nếu RAM trống của Windows dưới 700 MB ở 2 mẫu liên tiếp thì dừng job. Chốt này đã dừng 2 lần chạy (mục 5).

## 3. Kết quả

### 3.1 Bảng tổng hợp

| Lần chạy | Cấu hình | Tổng thời gian | Các stage (task, thời gian) | Spill Spark (bộ nhớ / đĩa) | ClickHouse SELECT | ClickHouse INSERT | Kết quả |
|---|---|---|---|---|---|---|---|
| A, mốc 15/11 | 1w × 500m | 2.868 s | s0: 1 task, 1.161 s · s2: 67 task, 1.665 s | **16.632 MiB** (154 lần × 108 MiB) | 1.032 s, 144 MiB | 10.035 lệnh, 951 s | hash đúng |
| B (= B1), mốc 15/11 | 1w × 500m | 2.719 s | s0: 1 task, 2.664 s | 0 | 2.646 s, 543 MiB | 10.000 lệnh, 801 s | hash đúng |
| **B1-500m** (đối chứng hôm nay) | 1w × 500m | *dừng ở 1.171 s* (49,98% dữ liệu). Ước tính cả job **≈ 2.280 s** | s0: 1 task | 0 | 543 MiB | 4.998 lệnh, 336 s | (dừng giữa chừng) |
| **A-M** | 1w × **3 GB** (2g) | **2.560 s** | s0: 1 task, 1.041 s · s2: 67 task, 1.493 s | **8.640 / 3.240 MiB** (9 lần × ~992 MiB, chỉ ở s0) | 839 s, 134 MiB | 10.035 lệnh, 751 s | **hash đúng** |
| **B1-M** | 1w × **3 GB** (2g) | **2.253 s** | s0: 1 task, 2.210 s | 0 | 2.192 s, 542 MiB | 10.000 lệnh, 679 s | **hash đúng** |
| **B2-M** | 1w × **3 GB** (2g) | **2.230 s** | s0: 1 task, 2.168 s | 0 | 2.158 s, **1,53 GiB, spill 2,43 GiB** | 10.000 lệnh, 636 s | **hash đúng** |
| **A-P** | **2w** × 1,5 GB (1g) | *dừng ở 1.903 s* (89%). Ước tính cả job **≈ 2.000–2.050 s** | s0: 1 task, 969 s · s2: 67 task, 58 task xong sau 911 s (29 + 29 task chia cho 2 executor) | 8.832 / 3.316 MiB (23 lần × 400 MiB, chỉ ở s0) | 775 s, 133 MiB | 8.941 lệnh, 925 s | (dừng giữa chừng) |
| **C-P** | **2w** × 1,5 GB (1g) | **1.640 s** | s0: **2 task song song**, 1.596 s (1 task trên mỗi worker) | 0 | 2 câu song song: 1.570 s và 1.547 s, 543 MiB mỗi câu | 10.000 lệnh, 955 s | **hash đúng** |
| **B1-P** (thăm dò 4 phút) | **2w** × 1,5 GB (1g) | dừng chủ động ở 246 s | s0: **1 task**. Executor ở `spark-worker-2`: **0 task** | 0 | — | — | — |
| **SQL** (`sql/load_bronze_product_snapshot.sql`) | chỉ ClickHouse | **133,6 s** (127,5 – 145,6) | 1 câu `INSERT … SELECT` | — | (cùng câu) RAM đỉnh 1,02 GiB, spill 0 | 32 part | **hash đúng** |

Cách ước tính cho hai lần chạy bị dừng:
- **B1-500m:** tốc độ ghi đều 4.516 dòng/s (đo từ giây 300 đến 1.100). Phần còn lại 5 triệu dòng mất khoảng 1.110 s nữa.
- **A-P:** stage 2 ghi với tốc độ 9.869 dòng/s và còn khoảng 1,1 triệu dòng, nên cần thêm khoảng 110–150 s.

RAM đỉnh (lấy mẫu 30 s, `docker stats`):

| Lần chạy | worker 1 | worker 2 | `spark_master` (driver) | ClickHouse | Đỉnh heap / RSS của executor (event log) |
|---|---|---|---|---|---|
| A-M | **2.186 MiB** / 3 GB | — | 914 MiB | 671 MiB | heap 1.697 MiB, execution 1.007 MiB, RSS 2.035 MiB |
| B1-M | 556 MiB / 3 GB | — | 927 MiB | 831 MiB | heap **159 MiB**, execution 0, RSS 394 MiB |
| B2-M | 555 MiB / 3 GB | — | 928 MiB | **1.920 MiB** | heap 158 MiB, RSS 390 MiB |
| A-P | 924 MiB / 1,5 GB | **1.405 MiB** / 1,5 GB | 862 MiB | 716 MiB | exec trên w2 (stage 0): heap 892, execution 414, RSS 1.222 MiB |
| C-P | 554 MiB | 592 MiB | 877 MiB | 1.256 MiB | mỗi executor: heap 152–163 MiB, RSS 391–401 MiB |

### 3.2 Spill: thêm RAM có hết spill không?

**Spill theo stage của job A (`dropDuplicates`):**

| Executor (bộ nhớ hợp nhất) | Stage 0: đọc + sort phía map (1 task, 10,05 triệu dòng) | Stage 2: sort sau shuffle (67 task) | Tổng |
|---|---|---|---|
| 500m (≈ 110 MiB), 15/11 | **87 lần × 108 MiB = 9.396 MiB** | **67 lần** (1 lần/task) **= 7.236 MiB** | 16.632 MiB |
| 1g (≈ 434 MiB), A-P | **23 lần × 400 MiB = 9.200 MiB** (event log: 8.832 MiB bộ nhớ / 3.316 MiB đĩa) | **0** | 9.200 MiB |
| 2g (≈ 1.008 MiB), A-M | **9 lần × ~992 MiB = 8.928 MiB** (event log: 8.640 MiB bộ nhớ / 3.240 MiB đĩa) | **0** | 8.928 MiB |

(Số "lần × MiB" lấy từ log executor. Số "bộ nhớ / đĩa" lấy từ event log. Chênh lệch nhỏ giữa hai nguồn là do Spark tính lần spill cuối khác nhau.)

**Vì sao stage 0 vẫn spill dù có thêm RAM:**
1. Spark viết lại `dropDuplicates(["idempotency_key"])` thành `Aggregate(first(…))`. Bộ đệm của `first()` trên cột chuỗi có độ dài thay đổi, nên Spark không dùng được `HashAggregate` mà phải dùng **`SortAggregate`**: **sort toàn bộ dòng** theo key, rồi mới gom.
2. Job đọc JDBC trong **1 partition**, nên stage 0 chỉ có 1 task. Task đó phải sort cả 10,05 triệu dòng. Lượng này chiếm khoảng 9 GB khi nằm trong bộ nhớ (chuỗi dài, mô tả sản phẩm) và khoảng 3,5 GB sau khi nén thành shuffle.
3. `idempotency_key` gần như duy nhất (10,05 triệu dòng → 10 triệu key), nên gom phía map không bớt được dòng nào. Mọi dòng đều phải đi qua sort.
4. Bộ nhớ thực thi chỉ là 0,1–1 GB, nên Sorter phải ghi ra đĩa mỗi khi đầy. **Tổng lượng ghi ra luôn xấp xỉ tổng dữ liệu (≈ 9 GB)**. RAM chỉ quyết định mỗi lần ghi to bao nhiêu (108 → 400 → 992 MiB), nên số lần spill giảm (87 → 23 → 9) nhưng tổng spill không giảm.
5. Muốn stage 0 không spill thì bộ nhớ thực thi phải ≥ khoảng 9 GB, tức heap khoảng 16 GB. Máy này không có. Kể cả có, dữ liệu raw lớn thêm là lại spill.

**Vì sao stage 2 hết spill từ 1g:**
- Sau shuffle, AQE gộp còn 67 partition. Mỗi task nhận khoảng 3.553 / 67 ≈ 53 MiB dữ liệu nén. Đỉnh execution memory đo được là 180–196 MiB mỗi task.
- Mức này lớn hơn 110 MiB, nên executor 500m spill đúng 1 lần mỗi task (67 lần).
- Mức này nhỏ hơn 434 MiB và 1.008 MiB, nên executor 1g và 2g không spill.

**Spill đi đâu:** nhờ `SPARK_LOCAL_DIRS` (thay đổi ngày 15/11), spill và shuffle nằm ở `docker_mount/spark_standalone/spark_worker_N/local` trên ổ E:.
- Đỉnh khoảng **6,4 GB** (A-M) và **6,8 GB** (A-P), gồm 3,5 GB shuffle và 3,2–3,3 GB spill.
- Khi app kết thúc, thư mục được xoá, và sau mỗi lần chạy đều đã về 0.
- `docker_data.vhdx` cả ngày chỉ tăng 128 MiB (18.590 → 18.718 MiB). Phần này đến từ việc tạo lại container worker 4 lần và các file trong `/tmp` của `spark_master` (event log, bản copy job), **không phải spill**.

**Job mới (B1, B2, C) không spill ở bất kỳ cấu hình nào:**
- Không có shuffle, sort hay gom nhóm trong Spark. Dòng đi thẳng: JDBC → chuẩn hoá → INSERT.
- Đỉnh execution memory là 0 và heap chỉ khoảng 160 MiB.
- Riêng B2 khiến **ClickHouse** spill, xem mục 3.5.

### 3.3 Tốc độ: thêm RAM có nhanh hơn không?

**Đối chứng cùng ngày cho job B1.** Phép so có ý nghĩa nhất là cùng job, cùng ngày, chỉ khác RAM:

| B1, cùng ngày 17/11 | Số dòng đã ghi sau 600 s | Sau 1.100 s | Tốc độ ổn định (giây 300 → 1.100) | Tốc độ cả pha ghi |
|---|---|---|---|---|
| executor **500m** (B1-500m) | 2.624.000 | 4.740.000 | **4.516 dòng/s** | 4.519 dòng/s |
| executor **2g** (B1-M) | 2.378.000 | 4.667.000 | **4.638 dòng/s** | 4.585 dòng/s |
| executor 2g, bản B2 (B2-M) | 2.334.000 | 4.685.000 | 4.758 dòng/s | 4.699 dòng/s |

- Chênh lệch giữa 500m và 2g là **2,6%**, nằm trong sai số giữa các lần chạy. Bench SQL hôm nay dao động 127,5–145,6 s, tức ±7%.
- **RAM không ảnh hưởng tới tốc độ của B**, vì job không cần bộ nhớ: heap đỉnh khoảng 160 MiB. RAM thêm không được dùng tới.
- So với ngày 15/11 thì B1-M nhanh hơn 17% (2.253 s so với 2.719 s). Nhưng B1-500m hôm nay cũng nhanh tương đương (ước tính 2.280 s). Như vậy **mức −17% đó là do máy hôm nay khác hôm 15/11** (tải nền, nhiệt độ CPU), không phải do RAM. Chính ClickHouse cũng xử lý INSERT nhanh hơn: 68 ms mỗi lệnh hôm nay, so với 80 ms ngày 15/11.

**Job A** (không có đối chứng 500m cùng ngày, mục 5):
- A-M 2.560 s so với 2.868 s ngày 15/11, tức −10,7%. Mức này **nhỏ hơn** mức chênh giữa hai ngày đo được ở B (−16 đến −17%).
- Theo stage: s0 1.041 s so với 1.161 s (−10%), s2 1.493 s so với 1.665 s (−10%). Hai stage giảm đều nhau, dù stage 2 đã hết hẳn spill còn stage 0 vẫn spill gần như cùng lượng. Nếu bỏ spill mà nhanh hơn thì stage 2 phải giảm nhiều hơn stage 0.
- **Kết luận: không thấy job A nhanh hơn nhờ RAM.** Nếu có thì mức cải thiện nhỏ hơn chênh lệch giữa hai ngày đo.

**Vì sao spill gần như không làm chậm job:**
- Sort phải làm dù có spill hay không, vì `SortAggregate` luôn sort.
- Spill chỉ thêm phần ghi tuần tự khoảng 3,2 GB dữ liệu nén ra ổ local, rồi đọc lại để merge. Phần I/O này chỉ mất vài chục giây trên tổng khoảng 1.000 s của stage 0.
- Cái giá lớn của spill là **dung lượng đĩa** (6,4–6,8 GB tạm thời), không phải tốc độ. Điều này khớp với kết luận ngày 15/11.

**Thời gian thật sự đi đâu (B1-M, 1 task, 2.206 s):**
- **1.383 s CPU của Spark** (63%): giải mã JDBC theo dòng, regex chuẩn hoá, gắn tham số cho lệnh INSERT. GC chiếm 98 s trong đó.
- **679 s chờ ClickHouse xử lý 10.000 lệnh INSERT × 1.000 dòng** (31%). Spark JDBC gửi lệnh đồng bộ: task đứng chờ trong lúc lệnh INSERT chạy.
- Phần còn lại là chờ đọc. Câu SELECT chạy suốt cùng lúc, chỉ 96 s CPU phía ClickHouse.

Cả hai phần lớn đều không liên quan tới RAM. Phần thứ nhất cần thêm **CPU hoặc thêm partition**. Phần thứ hai cần **batch INSERT lớn hơn** (`batchsize`, chưa thử).

### 3.4 Tốc độ: 2 worker có nhanh hơn không?

**B1 trên 2 worker (thăm dò, [`probe_*.json`](spark_bench/results/B1-P/)):**

```
stages    [(0, 'ACTIVE', numTasks=1, active=1)]
executors driver
          1 @ spark-worker-1: activeTasks=1
          0 @ spark-worker-2: activeTasks=0   (event log: heap đỉnh 0, chưa từng chạy task)
```

`spark.read.format("jdbc").option("query", …)` không có `partitionColumn` hay `predicates`, nên Spark tạo **1 partition**, tức 1 task. Worker 2 vẫn được cấp executor (giữ 1 core và RAM) nhưng **không có việc**. Vì vậy với job B hiện tại, thêm worker không giúp gì. Lần thăm dò dừng ở phút thứ 4, không chạy hết 37 phút.

**Khi job có nhiều partition:**

| | 1 worker | 2 worker | Tăng tốc |
|---|---|---|---|
| **C so với B1**: cả job (đọc + chuẩn hoá + ghi) | B1-M: 2.253 s, 4.638 dòng/s | **C-P: 1.640 s, 6.621 dòng/s** | **1,37× theo tổng thời gian, 1,43× theo tốc độ** |
| **A stage 2**: chuẩn hoá + ghi sau shuffle | A-M: 1.493 s, 6.748 dòng/s | A-P: 9.869 dòng/s (29 + 29 task chia đều cho 2 executor) | **1,46×** |
| **A stage 0**: đọc JDBC + sort, 1 task | A-M: 1.041 s | A-P: 969 s | không song song được. Đây là phần sàn khoảng 1.000 s của job A |

Như vậy A trên 2 worker ước tính mất khoảng 2.000–2.050 s, nhanh hơn A-M khoảng 20%. Đây chính là phần stage 2 được chia cho 2 executor.

**Vì sao không nhanh gấp 2 (số đo):**

| Chỉ số | 1 executor | 2 executor chạy cùng lúc | |
|---|---|---|---|
| CPU Spark cho mỗi dòng: B1/C | 138 µs/dòng (1.383 s / 10 triệu) | **198 µs/dòng** (1.977 s / 10 triệu) | **+43%** |
| CPU Spark cho mỗi dòng: A stage 2 | 55 µs/dòng | **78 µs/dòng** | **+40%** |
| Thời gian trung bình 1 lệnh INSERT phía ClickHouse | 68 ms (B1-M), 75 ms (A-M) | **96 ms** (C-P), **103 ms** (A-P) | +40% |
| Thời gian merge part trong cửa sổ chạy | 1.082 s (B1-M) | 1.391 s (C-P) | |

Hai executor không có 2 máy riêng. Chúng chia **cùng một CPU laptop** (i7-1165G7: 4 nhân, 8 luồng) với ClickHouse (2 core), driver, Windows và các ứng dụng đang mở:
- **Phía Spark:** khi nhiều nhân cùng chạy, xung nhịp turbo giảm và hai luồng có thể nằm chung một nhân vật lý (hyper-threading). Kết quả là CPU tốn cho mỗi dòng tăng khoảng 40%.
- **Phía ClickHouse:** hai luồng INSERT tạo 10.000 part nhỏ, và các lượt merge nền tranh 2 core với chính các lệnh INSERT.

Trên một cụm thật (mỗi worker một máy), phía Spark sẽ tăng gần tuyến tính. Khi đó nút thắt còn lại là ClickHouse phải nhận 10.000 lệnh INSERT nhỏ.

### 3.5 B1 (`cityHash64`) so với B2 (so chuỗi `idempotency_key`)

| | B1-M | B2-M |
|---|---|---|
| Tổng thời gian | 2.253 s | 2.230 s (−1%, trong sai số) |
| Câu SELECT chính: RAM đỉnh / spill phía ClickHouse | 542 MiB / 0 | **1,53 GiB / 1,22 GiB** |
| Query dò schema `… WHERE 1=0` (Spark gửi trước khi đọc) | 14 s, 540 MiB | **38 s, 1,51 GiB, spill 1,22 GiB** |
| Tổng spill phía ClickHouse mỗi lần chạy | 0 | **2,43 GiB** |
| Container ClickHouse, RAM đỉnh | 831 MiB | **1.920 MiB** / 3 GB |
| Kết quả | hash đúng | hash đúng |

- Spark không thấy khác biệt, vì câu SELECT chạy dạng streaming trong suốt khoảng 36 phút, song song với việc ghi. Phần ClickHouse tốn thêm bị che đi.
- Nhưng B2 làm ClickHouse gom nhóm trên 10 triệu chuỗi hex 64 ký tự thay vì 10 triệu số `UInt64`. RAM lên quá ngưỡng `max_bytes_ratio_before_external_group_by` = 0,5, nên ClickHouse tự spill. Việc này xảy ra **2 lần** mỗi lần chạy, vì query dò schema cũng phải dựng đủ tập `IN`.
- Raw lớn thêm khoảng 50% thì B2 dễ chạm trần 2,7 GiB của ClickHouse (`MEMORY_LIMIT_EXCEEDED`), hoặc spill nhiều hơn.
- Kết quả của hai bản giống nhau, vì B1 vốn đúng tuyệt đối kể cả khi va chạm hash: hai key khác nhau mà trùng hash chỉ bị đẩy sang nhánh `GROUP BY` theo key thật.
- Khớp với kết quả đo ngày 16/11 (D1 so với D2 trong `BRONZE_SQL_PERFORMANCE.md` mục 5.4). **Nên giữ B1.**

### 3.6 So với SQL

Loader SQL được chạy lại cùng ngày, sau các lần chạy Spark, trên cùng ClickHouse: `RUNS=3 STAGES="loader_mt" run_bench.sh`. Số liệu ở [`results/sql/`](spark_bench/results/sql/).

| | **SQL** | C-P (Spark, 2 worker) | B1-M (Spark, 1 worker 3 GB) | A-M (Spark cũ, 1 worker 3 GB) |
|---|---|---|---|---|
| Thời gian | **133,6 s** (127,5 – 145,6) | 1.640 s | 2.253 s | 2.560 s |
| Chậm hơn SQL | 1× | **12,3×** | **16,9×** | **19,2×** |
| CPU | **151 s** (ClickHouse) | ≥ 2.339 s (1.977 Spark + 179 SELECT + 183 INSERT) | ≥ 1.618 s (1.383 + 96 + 139) | ≥ 1.602 s (1.386 + 44 + 173) |
| Part mới trong bảng đích | **32** | 10.000 | 10.000 | 10.035 |
| Spill | 0 | 0 | 0 | 8,6 GB (Spark) |
| RAM đỉnh | ClickHouse 1,02 GiB | 2 executor × ~400 MiB + driver + ClickHouse 1,26 GiB | executor 394 MiB + driver + ClickHouse 831 MiB | executor 2 GB + driver + ClickHouse |
| Kết quả | **hash đúng** (`9980225000634678051`) | đúng | đúng | đúng |

Số CPU của Spark chưa tính CPU của các lượt merge 10.000 part phía ClickHouse.

Số SQL hôm nay khớp với ngày 16/11 (132,7 s), nên bench ổn định.

**Vì sao SQL nhanh hơn ngay cả khi Spark có thêm RAM và thêm worker:**
1. **Dữ liệu không rời ClickHouse.** Spark phải chuyển 10 triệu dòng qua JDBC thành object JVM, chạy regex trên từng dòng, rồi gắn tham số cho từng dòng để gửi lại. Riêng phần CPU của Spark là khoảng 1.380 s. SQL làm đọc, loại trùng, chuẩn hoá và ghi trong 151 s CPU, nhờ thực thi theo cột, vector hoá, mỗi khối 65 nghìn dòng.
2. **1 câu `INSERT … SELECT` tạo 32 part, Spark tạo 10.000 part** (`batchsize` mặc định là 1.000). Riêng phía ClickHouse đã tốn 636–955 s cho INSERT và khoảng 1.000–1.400 s cho merge nền.
3. **Thêm RAM không chạm tới cả hai nguyên nhân trên.** Thêm worker chỉ chia nguyên nhân 1 cho nhiều core, nhưng các core đó cùng nằm trên một máy, và ClickHouse vẫn phải nhận đủ 10.000 lệnh INSERT.

## 4. Giải thích tổng hợp

1. **Spill của job cũ là do thuật toán, không phải do thiếu RAM.** `dropDuplicates` trên key gần như duy nhất trở thành `SortAggregate` trên toàn bộ 10 triệu dòng, trong 1 task. Dữ liệu (khoảng 9 GB trong bộ nhớ) luôn lớn hơn bộ nhớ thực thi (0,1–1 GB), nên tổng lượng spill gần như cố định. Cách chữa đúng là loại trùng trong ClickHouse (B1), không phải tăng RAM.
2. **Tốc độ của Spark ở đây phụ thuộc CPU cho mỗi dòng và số lệnh INSERT, không phụ thuộc RAM.** Job mới chỉ cần khoảng 160 MiB heap. 500m và 2g cho cùng tốc độ.
3. **Thêm worker chỉ có ích khi có nhiều partition.** Job đọc JDBC 1 partition chỉ dùng được 1 core. Thêm `predicates` (bản C) thì dùng được cả 2 core. Trên laptop này, tranh chấp CPU và ClickHouse làm hiệu quả song song chỉ đạt khoảng 70% (1,43× thay vì 2×).
4. **Muốn nhanh hơn một bậc thì phải bỏ đường đi qua JDBC.** Loader SQL nhanh hơn 12–19 lần so với mọi cấu hình Spark đã thử, kết quả giống hệt, và không spill.

## 5. Hạn chế của lần đo

| # | Nội dung |
|---|---|
| 1 | **Không đo đúng 2 worker × 3 GB.** Máy thiếu RAM, nên tách thành M (1 × 3 GB) và P (2 × 1,5 GB). Mục 3.2–3.3 cho thấy RAM không ảnh hưởng tới tốc độ, và từ 1g trở lên stage 2 đã hết spill. Vì vậy 2 × 3 GB sẽ cho kết quả gần như P về tốc độ và gần như M về spill (stage 0 vẫn spill, mỗi lần khoảng 992 MiB) |
| 2 | **Hai lần chạy bị chốt bảo vệ RAM dừng giữa chừng:** A-P ở 89%, B1-500m ở 50%. RAM trống của Windows tụt xuống 629–649 MB do ứng dụng khác; các container không tăng RAM. Hai lần này được so theo tốc độ ghi trong cùng khoảng thời gian (job chảy đều nên tốc độ ổn định), và tổng thời gian chỉ là ước tính |
| 3 | **Không có đối chứng A-500m cùng ngày.** Tôi bỏ lần chạy 48 phút này vì RAM của máy liên tục xuống thấp. Kết luận "RAM không làm A nhanh hơn" dựa trên: mức chênh giữa hai ngày đo được ở B1 (−17%) lớn hơn mức chênh của A (−11%); và stage 2 hết spill nhưng không giảm nhiều hơn stage 0 |
| 4 | Mỗi cấu hình chạy 1 lần. Sai số tham khảo: ±7% (SQL hôm nay) và ±2,6% (B1 500m so với 2g) |
| 5 | Máy dev đang mở nhiều ứng dụng (VS Code khoảng 4,4 GB). Claude Code đã dừng shell nền 3 lần (B1-M, A-P, B1-P) vì RAM thấp. Mỗi lần chỉ shell bao ngoài bị dừng: script đo vẫn sống, và job Spark vẫn chạy tách rời trong container. Thời gian, event log và các mẫu 30 s đều đầy đủ (đã kiểm tra, không có khoảng trống > 90 s) |
| 6 | Hai lần chạy đầu bị hỏng do lỗi script đo, đã sửa và chạy lại, không ảnh hưởng số liệu: (a) đường dẫn Windows của `docker cp`; (b) file do `docker cp` tạo ra thuộc root nên `rm` thất bại. Ở lần hỏng đầu, một tiến trình lấy mẫu còn sót ghi thêm mẫu vào `A-M/samples.csv`, nên tệp này dày gấp đôi; giá trị đỉnh không bị ảnh hưởng |
| 7 | Chưa thử `batchsize` lớn (10.000 lệnh INSERT → 200 lệnh) và chưa thử `predicates` với N > 2. Đây là hai hướng tăng tốc tiếp theo nếu vẫn giữ Spark |

## 6. Cách chạy lại

```bash
cd <repo>
B=src/python/ETL/b_bronze/spark_bench
python $B/make_variants.py                     # tạo variants/A, B1, B2, C (A lấy từ variants/deployed = docker cp ra từ spark_master)
docker exec clickhouse_server clickhouse-client --user=clickhouse --password=<pw> -d ecommercial_warehouse \
  -q "CREATE TABLE IF NOT EXISTS bronze_product_snapshot__sparkbench AS bronze_product_snapshot"
docker start spark_master

# cấu hình M: 1 worker × 3 GB
docker compose -f docker-compose.yml -f $B/compose.1w-3g.yml up -d --no-deps spark_worker_1
bash $B/measure_spark.sh run A-M A 2g   && bash $B/after_run.sh A-M    # after_run: số đo ClickHouse + fingerprint + event log, rồi TRUNCATE
bash $B/measure_spark.sh run B1-M B1 2g && bash $B/after_run.sh B1-M

# cấu hình P: 2 worker × 1,5 GB
docker compose -f docker-compose.yml -f $B/compose.2w-1g5.yml up -d --no-deps spark_worker_1 spark_worker_2
bash $B/measure_spark.sh run C-P C 1g   && bash $B/after_run.sh C-P

# shell bị dừng giữa chừng: job vẫn chạy trong container
bash $B/watch_run.sh <label>          # lấy mẫu tiếp + chốt RAM
bash $B/measure_spark.sh collect <label>   # thu số liệu khi job xong

# trả lại như cũ
docker compose up -d --no-deps spark_worker_1 && docker rm -f spark_worker_2 && docker stop spark_worker_1 spark_master
docker exec clickhouse_server clickhouse-client … -q "DROP TABLE bronze_product_snapshot__sparkbench SYNC"

python $B/summarize.py                 # results/summary.csv
OUT_DIR=$B/results/sql RUN_ID=<id> RUNS=3 STAGES="loader_mt" bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # SQL
```

Biến môi trường `MIN_FREE_MB` (mặc định 700) đặt ngưỡng RAM trống của Windows để dừng job.

## 7. File

Mọi file đều mới. Không sửa job, DDL hay `docker-compose.yml`.

| File | Vai trò |
|---|---|
| `BRONZE_SPARK_RESOURCE_TEST.md` | báo cáo này |
| `spark_bench/compose.1w-3g.yml`, `compose.2w-1g5.yml` | override compose cho cấu hình M và P |
| `spark_bench/make_variants.py`, `variants/` | tạo và lưu 4 biến thể job (`variants/deployed/` là bản copy ra từ `spark_master`) |
| `spark_bench/measure_spark.sh`, `watch_run.sh`, `after_run.sh` | chạy, lấy mẫu, thu số liệu, dọn bảng nháp |
| `spark_bench/parse_eventlog.py`, `ch_side.sql`, `summarize.py` | đọc event log (zstd), số đo phía ClickHouse, bảng gộp |
| `spark_bench/results/<label>/` | số liệu thô từng lần chạy: `timing.txt`, `eventlog/`, `stages.csv`, `executors.csv`, `ch_side.tsv`, `fingerprint.tsv`, `samples.csv`, `worker*_stderr.log`, `abort.txt` |
| `spark_bench/results/baseline_15-11/` | mốc ngày 15/11 (thời gian, số đo ClickHouse, spill theo stage tách từ log executor cũ) |
| `spark_bench/results/insert_rate_by_time.tsv`, `summary.csv` | tốc độ ghi theo thời gian, bảng gộp |
| `spark_bench/results/sql/` | bench SQL hôm nay và fingerprint kết quả |

Trạng thái sau khi đo giống lúc trước khi đo:
- Chỉ `clickhouse_server` chạy. `spark_master` và `spark_worker_1` đã tắt, `spark_worker_1` về lại cấu hình gốc (1 GB).
- `spark_worker_2` đã xoá. Thư mục mount `docker_mount/spark_standalone/spark_worker_2/` do compose tạo vẫn còn, chứa log của executor.
- Bảng nháp đã DROP. `bronze_product_snapshot` thật không đổi (10.000.000 dòng, `ingested_at` = 14/11).
- Thư mục job deploy trong `spark_master` không bị đụng tới.
