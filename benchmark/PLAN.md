# Kế hoạch: bộ dữ liệu giả lập Tiki 10 triệu snapshot và load test theo tầng (1/3/5/7/10 triệu)

## Context

Đồ án cần số liệu **throughput, consumer lag, processing latency** cho từng tầng
`Kafka → raw → bronze → silver → gold → mart` ở 5 mức dữ liệu. Bộ test hiện có
(`src/sql_script/clickhouse/test_data/`) không dùng được cho việc này vì ba lý do:
- sinh thẳng vào raw nên bỏ qua Kafka;
- tên brand và seller là âm tiết ghép ngẫu nhiên;
- các phân phối gần như chia đều.

Kết quả cần có:
1. Một bộ CSV "trông thật", đúng định dạng message của `refresh_crawler.py` / `comment_crawler.py`. Bộ này gồm:
   - 10.000.000 message snapshot, 150.000 sản phẩm, 100 danh mục lá, khoảng 600.000 review;
   - neo vào dữ liệu Tiki thật trong `z_kafka-data/`.
2. Nạp **một lần** vào Kafka. Năm mức 1/3/5/7/10 triệu được cắt theo thời gian từ chính topic đó.
3. Thư mục `benchmark/` ở gốc repo có:
   - script tái lập;
   - mỗi mức một thư mục, gồm README kèm biểu đồ;
   - một README tổng có biểu đồ so sánh giữa các mức.
4. Sửa tại chỗ khóa idempotency của review. Khóa hiện tại làm mất phần lớn review.

---

## ▶ Phiên 29/11: làm thay các việc đã giao cho bạn, rồi chạy tiếp P5 → P8

> **Tạm dừng 29/11 theo yêu cầu, trước khi làm bất kỳ bước nào.** Chưa có thay đổi nào trên đĩa hay container.
> Khi bạn nói "làm tiếp":
> 1. chép phần ▶ này vào `benchmark/PROGRESS.md` (mục "Bước tiếp theo");
> 2. làm từ Bước 1.
>
> Đã chốt:
> - giảm heap Kafka trước khi nạp;
> - Spark **2 worker**, checkpoint dùng chung qua bind mount (Bước 2);
> - được phép `docker cp` vào `spark_master` (có backup và diff).

Trạng thái lúc lập kế hoạch:
- P0–P4 ✅.
- Bản đầy đủ đã sinh xong: `generate.exit = 0`, **0 lỗi bất biến**, 10.000.000 message (50.095 bản lặp), 150k sản phẩm, 5.975 seller.
  - Không đổi **50,06%**.
  - 586.732 review khác nhau (−2,2%), 642.274 message review.
- `dataset/VALIDATION.md` và 8 biểu đồ đã sinh lại lúc 00:40.
- `kafka_1`, `spark_master`, `spark_worker_1` đang tắt. RAM trống của Windows là 2,85 GB / 16 GB. Docker VM có 8 GB.

Bạn yêu cầu mọi bước ở đây, nên việc `docker cp` vào `spark_master` trong kế hoạch này là được phép. Mỗi lần copy đều backup bản cũ và diff trước.

### Bước 1. Dọn bản thử (bạn đã cho phép)
- Xóa bằng PowerShell `Remove-Item -Recurse` (không dùng `rm -rf`, vì lệnh này đã bị từ chối trước đó):
  - `benchmark/dataset/seed_v1/`;
  - `benchmark/data/{small,s10,s10b,s10c}` (khoảng 1 GB);
  - `benchmark/data/cat_check.py` (script nháp).
- Giữ `data/tmp/` (1,6 GB, các marker để chạy tiếp phase A) tới hết P8. `99_cleanup.sh` sẽ dọn thư mục này.

### Bước 2. Bật hạ tầng
1. **Kafka (bạn đã chọn giảm heap trước khi nạp):** heap của `kafka_1` là `-Xmx1G` trong khi container giới hạn 1g, nên nạp lô 10 triệu message dễ bị OOM-kill.
   - Cách làm: tạo `benchmark/docker/kafka-heap.override.yml` (chỉ đặt `KAFKA_HEAP_OPTS: "-Xms256m -Xmx512m"`) rồi chạy `docker compose -f docker-compose.yml -f benchmark/docker/kafka-heap.override.yml up -d --no-deps kafka_1`.
   - Dữ liệu nằm trên bind mount nên topic thật vẫn giữ nguyên.
   - Trả lại cấu hình cũ sau benchmark: `docker compose up -d --no-deps kafka_1`.
2. **Spark chạy 2 worker (bạn yêu cầu), nên checkpoint phải dùng chung.**
   - Vấn đề:
     - Structured Streaming cần một checkpoint mà mọi node cùng thấy (như HDFS).
     - Hiện tại chỉ `spark_master` mount `/opt/spark/checkpoints`, tới `docker_mount/spark_standalone/spark_master/checkpoints`. Trong đó chỉ có metadata của driver, `state/` gần rỗng.
     - State dedup thật của 2 job a_raw nằm trong filesystem của container `spark_worker_1`.
     - Có 2 worker mà không dùng chung thì task của một partition chạy sang worker kia sẽ không thấy state, nên dedup sai hoặc job lỗi.
   - Cách sửa: thêm vào `docker-compose.yml`, ở `volumes` của **cả `spark_worker_1` và `spark_worker_2`**, dòng
     `- ./docker_mount/spark_standalone/spark_master/checkpoints:/opt/spark/checkpoints`, kèm comment lý do.
     Khi đó master và 2 worker cùng thấy một thư mục trên E:. Job thật cũng chạy đúng với 2 worker.
   - Trước khi tạo lại `spark_worker_1`:
     - `docker cp spark_worker_1:/opt/spark/checkpoints/.` sang `docker_mount/spark_standalone/worker1_checkpoints_backup_20261129/`, để giữ state thật (container đang dừng vẫn cp được);
     - trộn các file `*_ck/state/**` vào thư mục dùng chung, **chỉ thêm file chưa có**, không ghi đè metadata của driver;
     - báo bạn số file và dung lượng.
   - Thứ tự bật:
     1. `docker start spark_master`, chờ healthy;
     2. `docker compose up -d --no-deps spark_worker_1 spark_worker_2`. Lệnh này tạo lại worker 1 với mount mới và tạo worker 2.
   - Kiểm tra:
     - `docker exec spark_worker_2 ls /opt/spark/checkpoints` thấy 2 thư mục `*_ck`;
     - UI master có 2 worker ALIVE.
3. Checkpoint benchmark: `file:///opt/spark/checkpoints/bench/<run>_<L>_raw_<kind>_ck`, cũng là giá trị mặc định của `load_raw_bench.py`. Thư mục này dùng chung và nằm trên E:, không ghi vào vhdx. Phải sửa:
   - `30_run_level.sh`: tham số `--checkpoint-root` của `s_raw`, và `s_setup` chỉ xóa checkpoint cũ một lần qua `spark_master`;
   - `99_cleanup.sh`: đường dẫn checkpoint.
4. RAM: thêm 1 worker tốn thêm khoảng 1 GB, trong khi máy còn khoảng 2,8 GB trống.
   - Spark nhận cả 2 executor (2 × 1 core × 500m), vì `spark-submit` không giới hạn số core.
   - Nếu `require_free_ram` (700 MB) chặn chạy, nhờ bạn đóng bớt ứng dụng.
   - README ghi môi trường: 1 master + 2 worker (1 core / 1g mỗi node) + ClickHouse (2 core / 3g) + Kafka (heap 512m).
5. Lưu memory: "Spark luôn dùng 2 worker, checkpoint dùng chung".

### Bước 3. Đưa code vào `spark_master` (backup và diff trước)
1. `docker cp` các bản trong container ra `<scratchpad>/container_backup/` (hoặc `docker exec cat`):
   - `ETL/a_raw/load_raw_review_snapshot.py`;
   - `ETL/b_bronze/preprocessing_func/product_snapshot_norm.py`;
   - `ETL/b_bronze/load_bronze_{product,review}_snapshot.py`.
2. `diff` với bản local rồi báo bạn chỗ khác.
3. Copy vào:
   - `src/python/ETL/a_raw/load_raw_review_snapshot.py` → `.../ETL/a_raw/`
   - `src/python/ETL/b_bronze/preprocessing_func/product_snapshot_norm.py` → `.../ETL/b_bronze/preprocessing_func/`
   - Nếu `load_bronze_*_snapshot.py` trong container khác bản local (ví dụ còn bản `dropDuplicates` cũ): copy bản local. Wrapper bronze của benchmark chạy đúng file đã deploy, nên bản cũ sẽ làm sai số đo.
   - `benchmark/jobs/*.py` → `/opt/spark/work-dir/spark_job/benchmark/` (thư mục mới).
4. File do `docker cp` tạo ra thuộc root. Đọc thì không sao; khi cần dọn thì dùng `docker exec -u root`.
5. Kiểm tra lại bằng md5sum trong container so với bản local.
6. Mỗi lần sửa `benchmark/jobs/*` trong lúc chạy thử, copy lại đúng file đó (có diff).

### Bước 4 (P5). Nạp Kafka một lần
1. Sửa nhỏ `scripts/py/load_kafka.py`: thêm mức thử **`100k`** vào `LEVELS` (đặt tên `100k` khi L < 1 triệu) để chạy thử P6 / P7 trong vài phút. `bench.env` `LEVELS` vẫn là 1M…10M.
2. `bash benchmark/scripts/20_load_kafka.sh`: chạy tách rời trong container `load_kafka`. Theo dõi bằng Monitor, vòng until chờ `data/load_kafka.exit` và theo dõi `docker stats kafka_1`. Không dùng vòng bash nền (đã bị dừng vì thiếu RAM).
3. Kiểm tra `data/kafka_levels.json`:
   - tổng offset sản phẩm = 10.000.000, review = 642.274;
   - `offsets_for_times_check` đều `true`;
   - số message chia đều 3 partition.
4. Nếu `kafka_1` vẫn chết: chạy `20_load_kafka.sh --reset` (chỉ xóa topic `bench_*`).

### Bước 5. Chỉnh `validate.py` (nhỏ, chạy lại tách rời khi Kafka nạp xong)
- Sửa 2 lỗi hiển thị trong `VALIDATION.md`:
  - "từ `benchmark/data/data`";
  - ô seed của KS hiện `0`, cần hiện `—`.
- Chỉ số theo thứ (đo được 1.03/1.04/**0.91/0.93**/1.04/1.01/1.03, bộ sinh dùng 0.96…1.07): thêm bước loại 3 ngày trước mỗi sale và ngày crawler ngừng. Các ngày trước sale bị giảm khoảng 15% và rơi đúng vào T4/T5.
  - Nếu vẫn không ra mẫu thì ghi giới hạn vào `DATASET.md`: khoảng crawl thích ứng tới 96 giờ làm nhòe biên độ ±6%.
  - Kiểm chứng thật làm ở mức 10M: `mart_kpi_daily` trong `bench_warehouse`.
- Chạy lại: `bench_detach validate python dataset/validate.py --data data` (khoảng 11 phút), trước khi bật Spark.

### Bước 6 (P6). Chạy thử pipeline ở mức `100k`
- `RUN=t0 bash benchmark/scripts/30_run_level.sh 100k setup raw bronze_spark bronze_sql silver gold mart serve`, chạy từng stage một. Sửa lỗi ngay khi gặp (ghi lại trong PROGRESS).
- Điểm cần soi:
  - raw: dừng đúng tại offset của mức, raw = N − bản lặp, có file `raw_*_progress.jsonl` / `*_summary.json`;
  - RocksDB chạy được trên bind mount. Nếu lỗi lock thì dùng `--state hdfs` làm phương án dự phòng và ghi lại;
  - bronze: `PARITY OK`;
  - `serve`: 43 truy vấn không lỗi.
- Xong thì `collect_metrics.py --level 100k --run t0` ra `level_100k/metrics/`.

### Bước 7 (P7). Biểu đồ và báo cáo
- `scripts/py/make_charts.py` (dùng `vizstyle.py`, palette theo skill dataviz, mỗi biểu đồ 1 trục, không dùng 2 trục):
  - biểu đồ từng mức như mục 6 bên dưới;
  - chế độ `--compare` cho README tổng.
- `scripts/py/render_report.py`: sinh `level_<L>/README.md` từ `metrics/summary.json` và các CSV. Phần nhận xét để trống `<!-- nhận xét -->`.
- `scripts/50_report.sh`: collect, rồi charts, rồi render cho mọi mức có `DONE`, rồi tạo `comparison/` và `README.md` tổng.
- Chạy thử trên `level_100k`, mở PNG ra xem. Sau đó xóa `level_100k/`, DB `bench_warehouse` và checkpoint `t0`.

### Bước 8 (P8). Chạy thật
1. Viết `scripts/40_idempotency_test.sh` (mức 1M, như mục 5). Viết `scripts/00_setup.sh` (build image `bench-tools`, kiểm tra container và RAM).
2. **Cần bạn:**
   - đặt sleep = Never và cắm sạc;
   - đóng bớt ứng dụng nặng (`MIN_FREE_MB = 700` có thể chặn chạy).
3. Chạy `31_run_all.sh` tách khỏi Claude Code bằng `Start-Process` của PowerShell (cửa sổ ẩn, log ra `benchmark/run_all.log`). Tổng khoảng 6–7 giờ. Theo dõi bằng Monitor dựa trên các `DONE`.
4. Sau mỗi mức: `collect_metrics` (đã nằm trong `31_run_all.sh`), cập nhật PROGRESS.
5. Sau 10M:
   - DQ;
   - kiểm chứng dashboard trên `bench_warehouse`: smoke test 43/43 và mẫu theo thứ / ngày sale trong `mart_kpi_daily`;
   - `40_idempotency_test.sh`;
   - `50_report.sh`, viết nhận xét vào README tổng.
6. Trả `kafka_1` về cấu hình gốc (nếu đã dùng override). Hỏi bạn trước khi chạy `99_cleanup.sh`.

### Cập nhật PROGRESS.md
Cập nhật sau mỗi bước 1–8: bước vừa xong, bước tiếp theo kèm lệnh, file đã đổi, file đã copy vào container.

---

## Quyết định đã chốt

| # | Quyết định |
|---|---|
| 1 | Seed = `z_kafka-data/`. Chỉ trích **hồ sơ thống kê** để sinh dữ liệu; benchmark không phát lại message thật (lý do ở mục 1). |
| 2 | Sửa tại chỗ: review `idempotency_key = sha2(url_id ‖ user_name ‖ comment ‖ star_score ‖ prod_properties)` (mục 2). |
| 2b | Bộ sinh xuất "đã bán" đúng như Tiki hiển thị (`"1k"`…). Sửa tại chỗ `normalize_sold` cho cả Spark và SQL: `Nk` → N×1000 (mục 2b). |
| 3 | Raw → bronze đo **cả hai**: job Spark (1 lần / mức) và loader SQL (3 lần / mức, lấy median). Kiểm tra hai kết quả giống hệt nhau. |
| 4 | Mức N = N message `product_data_changes` đầu tiên theo `observed_at`. Review: các message có `observed_at ≤` thời điểm của message thứ N. |
| 5 | Khoảng **50%** cặp snapshot liền nhau của cùng sản phẩm giống hệt nhau (mọi trường trừ `observed_at`). Đây là tham số `--unchanged-target 0.50`, được hiệu chỉnh tự động. Dữ liệu thật đo được 51,75%, nên con số này hợp lý. |
| 6 | `description` ngắn (p50 khoảng 220, tối đa khoảng 450 ký tự). `additionalInfo` gồm 5–8 cặp `key_…: value_…`. Khoảng 1,2 KB / message, so với khoảng 13 KB ở dữ liệu thật. |

---

## 0. Chống đứt giữa chừng (hết token hoặc phiên bị ngắt)

Nguyên tắc: **mọi thứ đều nằm trên đĩa, không có gì chỉ nằm trong phiên chat.** Bất kỳ phiên mới nào cũng tiếp tục được trong vài phút.

1. **Bước đầu tiên khi bắt đầu làm:**
   - copy kế hoạch này vào `benchmark/PLAN.md`;
   - tạo `benchmark/PROGRESS.md`, gồm:
     - bảng các phase với trạng thái ⬜ / 🔄 / ✅;
     - "bước vừa xong";
     - "bước tiếp theo, kèm lệnh chạy";
     - file đã sửa và file đang chờ bạn copy vào container;
     - lỗi hoặc ghi chú đang mở.
   - Lưu memory "kế hoạch phải tính đến việc hết token".
2. **Chia nhỏ thành các phase, mỗi phase để repo ở trạng thái chạy được.** Cuối mỗi phase:
   - kiểm tra nhanh;
   - cập nhật `PROGRESS.md`;
   - báo bạn danh sách file đã đổi, để bạn commit nếu muốn.

   Trong một phase, viết file theo đơn vị nhỏ (mỗi module 150–300 dòng). Phase dở dang thì phần đã viết vẫn dùng lại được.

   | Phase | Nội dung | Kết quả kiểm tra |
   |---|---|---|
   | P0 | Sửa tại chỗ: khóa review + `normalize_sold` + `.gitignore` | parity Spark/SQL, cú pháp |
   | P1 | `bench_tools` image + `extract_seed.py` → `dataset/seed/` | file seed tồn tại, `seed_summary.json` khớp số ở mục 1 |
   | P2 | Bộ sinh: catalog + lịch crawl + định dạng (chạy `--scale 0.01`) | 100k message hợp lệ, đúng định dạng crawler |
   | P3 | Bộ sinh: động thái giá / bán / rating + review + hiệu chỉnh 50% | bất biến đạt ở `--scale 0.01` |
   | P4 | `validate.py` + `DATASET.md` + biểu đồ (vẫn ở quy mô nhỏ) | báo cáo hiển thị đúng |
   | P5 | Sinh **đầy đủ** 10 triệu (chạy tách rời) → `validate.py` → `load_kafka.py` | `kafka_levels.json`, tổng offset đúng |
   | P6 | Job Spark bản benchmark + `30_run_level.sh` theo từng stage, thử ở mức nhỏ (100k) | mỗi stage ra được số đo CSV |
   | P7 | `collect_metrics` / `make_charts` / `render_report`, chạy trên kết quả 100k | README mẫu cho một mức |
   | P8 | Chạy thật 1M → 3M → 5M → 7M → 10M, kiểm thử idempotency, DQ, README tổng | 5 thư mục mức + so sánh |

3. **Việc chạy lâu không phụ thuộc phiên Claude.** Gồm sinh dữ liệu, `extract_seed` (khoảng 17 phút), nạp Kafka và mọi stage benchmark.
   - Tất cả chạy tách rời: `docker compose run -d` / `docker exec -d`, có wrapper tự ghi `timing.txt`, `exit_code` và log ra đĩa.
   - Mỗi stage xong thì ghi `level_<N>/<stage>/DONE`, và **thu số đo ngay** từ `system.query_log` (vì TTL 7 ngày) rồi ghi ra CSV.
   - `31_run_all.sh` bỏ qua những stage đã có `DONE`. Stage dở dang thì xóa kết quả dở và chạy lại từ đầu stage đó.
   - Bộ sinh ghi theo shard (`part-NNN.csv.gz` + `.done`), nên chạy lại chỉ sinh các shard còn thiếu. Dữ liệu tất định nên kết quả giống hệt.
4. **Tiết kiệm token khi làm:**
   - không đọc lại file lớn hay log thô; đọc bản tóm tắt (`summary.csv`, 40 dòng cuối log);
   - quét `z_kafka-data` đúng 1 lần (P1), sau đó chỉ dùng `seed/`;
   - mọi số liệu trong README do script sinh ra, không viết tay từ log.
5. **Khi mở phiên mới:**
   - đọc `benchmark/PROGRESS.md` → `benchmark/PLAN.md`;
   - chạy `bash benchmark/scripts/status.sh`. Script này liệt kê phase / stage nào đã `DONE`, job nào đang chạy, dung lượng đĩa còn lại;
   - làm tiếp đúng "bước tiếp theo".

---

## 1. `z_kafka-data/` có dùng làm seed được không: **có, nhưng làm "hồ sơ", không phát lại nguyên**

I scanned the whole folder read-only, using `kafka-dump-log` in a throwaway container with a `:ro` mount:

| | Measured |
|---|---|
| Messages | `product_data_changes`: 634.648 (3 partitions); `user_review`: 13.059 |
| **Valid snapshots** (has a title) | **213.764 (33,7%)** across 26.467 products. 18.853 products have ≥ 2 snapshots. Period 23/10 → 10/11 |
| ⚠ Empty pages | Every field null: 77% on 09/11, 93% on 10/11, 100% on 11–12/11. **refresh_crawler has been broken since about 09/11.** Most likely Tiki changed the hashed CSS classes (`sc-…`) that the selectors depend on. Worth checking separately. |
| Unchanged between 2 consecutive valid crawls | **51,75%**. Matches the 50% target. This is a lower bound, because two crawler versions write numbers in different formats (float vs str). |
| Change rate by field | `sellerRateCount` 34,5%, `seller` 28,9% (seller **flickers empty**: 38.323 times), `sellPrice` 23,5%, `discount` 15%, `sold` 6,6%, `productRateCount` 3,9% |
| Sold | 49% equal 0, median 1, p90 51, p99 2.000. `"Nk"` format: 1.269 times. In the raw data sold **decreases 6.159 times and increases 6.202 times**, almost all from blank/0 cells (only 73 involve `k`) |
| Rating | 30% of products have a rating; 56% of those are exactly 5.0. Rating count: median 3, p90 42, p99 584. rating_cnt / sold has p90 0,25, and 62 cases > sold (noise) |
| Price | sellPrice p10 55k, p25 102k, **p50 190k**, p75 397k, p90 890k, p99 6,95M. 30% of products are discounted; typical levels 10/11/15/20/25/30/50% |
| Categories | 1.154 leaves, 26 L1. Nhà Sách Tiki 28%, Thời trang nữ 18%, Thời trang nam 9%, Nhà Cửa 8% … (heavily skewed) |
| Brand | 1.822 names. `OEM` / `No Brand` / empty = **46%**. 22 groups of spelling variants (`BIG FOX`/`BIGFOX`, `UGREEN`/`Ugreen`, `Thanh Long`/`Thành Long`) |
| Seller | 1.392. **Top 1% hold 34% of products, top 10% hold 76%.** Tiki Trading 10,6% |
| Origin / warranty | brandOrigin: empty 48%, VN 35%, CN 3%. madeIn: VN 42%, empty 40%, CN 8%, multi-valued (`Anh, Việt Nam`). warranty: empty 43%, Không 41%, Có 16% |
| Review | 2.378 products, 5,5 reviews per product. 5★ 80,7%, 4★ 14,2%, 3★ 2,5%, 2★ 0,9%, 1★ 1,7%. 60,7% have no comment. 13% have images. 9.995 users; about 0,8% are placeholder accounts (`Tài Khoản Zalo`, `Apple User`). About 1,6% have misaligned columns (`rate_time` containing `Size: …`) |

**Vì sao không phát lại thẳng vào benchmark:** đây là bản crawler cũ, nên định dạng khác bản đang chạy:
- payload là mảng `[{…}]`;
- không có `observed_at`;
- `sellPrice` / `discount` là số thực, `sellerRateCount` có dạng `"3 đánh giá"`;
- `description` bắt nhầm đoạn chữ về thuế của Tiki;
- `additionalInfo` dài khoảng 11–23 KB, chủ yếu là carousel sản phẩm khác.

Ngoài ra chỉ có 26,5 nghìn sản phẩm hợp lệ trong khoảng 18 ngày, và 66% message là trang trống. Benchmark cần 150 nghìn sản phẩm trong 88 ngày.

`extract_seed.py` chỉ dùng **snapshot hợp lệ**. Thống kê của sản phẩm lấy theo snapshot hợp lệ cuối cùng. Tỉ lệ thay đổi lấy trên các cặp hợp lệ, sau khi đã đưa số của 2 phiên bản crawler về cùng định dạng. Hồ sơ seed chỉ lưu tần suất họ / đệm / tên, không lưu tên người review.

**Dùng làm gì:** trích phân phối thật theo danh mục:
- tên sản phẩm, brand, seller, cây danh mục;
- giá, giảm giá, đã bán, rating, xuất xứ, bảo hành;
- tốc độ thay đổi giữa hai lần crawl;
- review: phân phối sao, bình luận, thuộc tính biến thể, kiểu tên người dùng, lỗi lệch cột.

Thêm vào `.gitignore`: `z_kafka-data/` (2,4 GB) và `benchmark/data/`.

---

## 2. Sửa tại chỗ khóa idempotency của review

**Vấn đề:** `comment_crawler.py` gán **một** `observed_at` cho mọi review của một lần crawl trang. Khóa hiện tại là `sha2(url_id ‖ observed_at)`, nên `dropDuplicates` chỉ giữ 1 review cho mỗi lần crawl. Trên dữ liệu thật, một lần crawl có tối đa 635 review dùng chung một khóa.

**Khóa mới:** `sha2(concat_ws('\u0001', url_id, user_name, comment, star_score, prod_properties), 256)`.
- Tính trên giá trị đã `trim`, NULL thay bằng `<NULL>`, giống bản cũ.
- Không chứa trường nào thay đổi khi crawl lại (`rate_time` là thời gian tương đối, `Đã viết`, `Đã nhận`), nên cùng một review crawl lại sẽ ra cùng khóa và bị loại. Đây đúng là yêu cầu 1.4 của thầy.
- Đo trên 13.059 review thật: chỉ `url_id + user_name + comment` thì gộp nhầm khoảng 2,7%, chủ yếu là một người có nhiều review comment rỗng trên cùng sản phẩm. Thêm `star_score + prod_properties` thì còn khoảng 0,15% (41 dòng mất, trong đó 22 dòng là bản trùng thật).

| File | Thay đổi |
|---|---|
| `src/python/ETL/a_raw/load_raw_review_snapshot.py` | `idempotency_cols` dùng khóa mới. Sửa luôn import hỏng `from python.ETL.a_raw.spark_streaming_listener` thành `from spark_streaming_listener` (chạy từ thư mục job thì import cũ báo lỗi). |
| `src/sql_script/clickhouse/test_data/generate_raw_user_review.sql` | Công thức khóa giống job. Từ đây 25 nghìn dòng "crawl lại" sẽ được loại ngay ở bronze. |
| `src/sql_script/clickhouse/data_quality/01_raw_dq.sql` | R07/R08 (review): hash nội dung **chỉ trên các trường ổn định**, để crawl lại không bị tính là va chạm. Bỏ R08b, thay bằng check "≥ 2 review khác nội dung dùng chung khóa". R10 tính lại khóa theo công thức mới. |
| `src/sql_script/clickhouse/data_quality/README.md` | Cập nhật các dòng R07, R08, R08b, R10. |
| `src/python/ETL/d_gold/10_load_gold_fact_review.sql` (chỉ comment dòng 3), `src/python/ETL/d_gold/GOLD_LAYER.md` (mục 13 / dòng 534) | Mô tả khóa mới. |

Job bronze review (Spark và SQL) không cần đổi: cả hai đã loại trùng theo `idempotency_key`.

### 2b. Sửa tại chỗ `normalize_sold` (đã bán ≥ 1000 hiển thị `"1k"`)

Hiện `"1k"` bị bỏ chữ `k` và thành 1. Sau khi sửa: `"1k"`, `"1.2k"`, `"1,2k"`, `"10k+"` → ×1.000 ; `"1tr"` → ×1.000.000 ; số thường giữ nguyên ; rỗng / NULL → 0. Cách làm giống `normalize_rating_count`: thứ tự ưu tiên triệu → nghìn → ghép chữ số.

| File | Thay đổi |
|---|---|
| `src/python/ETL/b_bronze/preprocessing_func/product_snapshot_norm.py` | `normalize_sold` |
| `src/python/ETL/b_bronze/sql/bronze_udf.sql` | `bronze_normalize_sold`, bản tương đương 1-1 |
| `src/python/ETL/b_bronze/sql/bench/parity_spark_vs_sql.py` | thêm ca biên `k` / `tr` vào bộ so Spark và SQL |
| `src/python/ETL/b_bronze/BRONZE_SQL_PERFORMANCE.md` (bảng 3.1), `src/python/ETL/d_gold/GOLD_LAYER.md` (mục bộ đếm lũy kế) | ghi chú |

Không động vào `spark_bench/variants/*`, vì đó là ảnh chụp của các lần đo cũ.

Sau khi sửa, bạn tự copy vào `spark_master` các file `load_raw_review_snapshot.py` và `preprocessing_func/product_snapshot_norm.py`. Dữ liệu cũ cần làm lại như sau:
- raw thật: reset checkpoint `load_raw_review_snapshot_ck` rồi đọc lại topic `user_review`. Dữ liệu vẫn còn trong retention 8760 giờ;
- test: chạy `run_test_pipeline.sh cleanup generate bronze silver gold mart check`.

---

## 3. Bộ dữ liệu giả lập

### 3.1 Nguyên tắc để dữ liệu "trông thật"

1. **Neo vào thật:**
   - dùng tên sản phẩm, brand, seller và cây danh mục thật;
   - mọi phân phối lấy từ seed theo từng danh mục lá, không dùng tham số tự đặt.
2. **Mô phỏng nhân quả bằng biến ẩn, không bốc ngẫu nhiên từng cột.** Mỗi sản phẩm có:
   - `popularity` (lognormal),
   - `quality` (Beta),
   - `price_strategy`.

   Mỗi seller có `size` (Pareto), `is_official`, `reprice_freq`, `fake_discount_propensity`. Từ các biến ẩn này mới sinh ra:
   - đã bán, rating, số review, đổi giá;
   - thị phần (seller lớn và official chiếm phần lớn).

   Nhờ vậy các tương quan đúng tự xuất hiện, ví dụ rating cao thì bán nhiều, official thì ít giảm giá ảo.
3. **Chuỗi thời gian theo quá trình.** Lượng bán là quá trình Poisson không đồng nhất, có:
   - hệ số theo thứ trong tuần;
   - ngày sale 9.9, 10.10, 11.11, Black Friday 27.11: gấp 3–8 lần với sản phẩm tham gia, giảm khoảng 15% trong 3 ngày trước sale, dồn số trong ngày sau sale;
   - độ co giãn theo giá;
   - vòng đời sản phẩm mới (tăng dần), một nhóm sản phẩm "đang lên".

   "Đã bán" và "số đánh giá" là bộ đếm lũy kế, nên **không bao giờ giảm**. Số đánh giá luôn ≤ đã bán: mỗi lượt bán sinh 1 rating với xác suất `r_p` lấy theo danh mục, có độ trễ giao hàng và sử dụng 2–10 ngày.
4. **Mô phỏng chính crawler như một "mô hình quan sát":**
   - lịch crawl thích ứng như `crawl_state`: khoảng cách giãn ra khi sản phẩm không đổi, đặt lại khi có thay đổi;
   - định dạng hiển thị: `"(2.7k+ đánh giá)"`, `"1k"`, `"-22%"`, `"87000₫"`, `"Chưa có đánh giá"`;
   - lỗi selector với tỉ lệ đo từ seed: seller rỗng chập chờn, `sellPrice` = `0.0` hoặc `"undefined"`, category rỗng, review lệch cột `rate_time` / `use_time`;
   - Kafka gửi lặp 0,5%;
   - một lần crawler ngừng chạy 10 giờ.

   Lỗi chỉ đụng các trường khác. "Đã bán" và số đánh giá **không giảm ở bất kỳ message nào**, đúng yêu cầu. Trang trống toàn bộ là loại lỗi chiếm 66% seed (xem mục 1); loại này để tham số `--blank-page-rate`, mặc định 0. Nếu bật, sold sẽ thành 0 như crawler thật.
5. **Nhiễu thực thể kèm đáp án.** Brand và seller có các biến thể viết hoa, `Official`, `Chính Hãng`, khoảng trắng, lỗi gõ, theo tỉ lệ đo từ seed. Đáp án thật nằm trong `truth/`, nên có thể chấm điểm entity resolution (yêu cầu 1.3).
6. **Kiểm chứng 3 lớp:**
   - bất biến cứng;
   - khoảng cách phân phối so với seed;
   - chính bộ DQ (`run_dq.sh`) và dashboard Streamlit chạy trên dữ liệu benchmark, như một bài "Turing test" bằng mắt.

### 3.2 Quy mô và khung thời gian

- Khung thời gian: `2026-09-01 → 2026-11-27` (+07:00), 88 ngày. Có đủ 9.9, 10.10, 11.11 và Black Friday (theo `gold_dim_date`), cùng một khoảng nền 30 ngày cho các sự kiện sau.
- 150.000 sản phẩm, `url_id` từ 3.000.001 đến 3.150.000. Dải này không trùng dữ liệu thật (< 1 triệu), test (1 triệu+) hay snapshot 18/11 (2 triệu+).
  - Khoảng 83% đã tồn tại từ trước khung thời gian.
  - Khoảng 17% lên sàn dần trong kỳ, dày hơn trong 2 tuần trước 11.11.
  - Khoảng 2,5% bị gỡ giữa kỳ.
- 100 danh mục lá chọn trong 1.154 lá của seed (ưu tiên lá đông, bảo đảm phủ ít nhất 20 trên 26 danh mục cấp 1). Tỉ trọng theo seed, ví dụ Nhà Sách khoảng 28%, Thời trang nữ khoảng 18%. Lệch, không chia đều.
- Snapshot: 9.950.000 duy nhất + 50.000 bản gửi lặp = **đúng 10.000.000 message**. Hệ số khoảng cách crawl được hiệu chỉnh để ra đúng số này.
  - Trung bình 66 lần crawl / sản phẩm.
  - Sản phẩm hot: 12 giờ / lần. Sản phẩm ế: giãn tới 96 giờ.
- Review: khoảng 600.000 review khác nhau (`Σ product_rate_cnt` lúc comment crawler ghé) + khoảng 10% lượt crawl lại, tổng khoảng 660.000 message.

### 3.3 Thuộc tính tĩnh

| Trường | Cách sinh |
|---|---|
| `title` | Mẫu từ tên thật cùng danh mục lá. Brand, mã model, màu, size, "Combo N" được tách thành chỗ trống rồi điền lại, trộn đầu và đuôi giữa các tên. Tỉ lệ tên trùng hệt khoảng 2%, tương ứng cùng một hàng do nhiều seller bán. |
| `brand` | Chỉ dùng **1.822 brand thật**, không bịa tên. Chọn theo tần suất **của danh mục đó**, kể cả tỉ lệ `OEM` / `No Brand` / rỗng (khoảng 46%). Mức độ tập trung khác nhau giữa các danh mục, phục vụ biểu đồ HHI 2.4. Biến thể tên (22 nhóm thật, cộng thêm biến thể viết hoa / `Official` / lỗi gõ) cố định theo từng listing. |
| `brandOrigin` / `madeIn` / `warranty` | Theo brand và danh mục (seed). Thống nhất với `additionalInfo`. |
| `seller` | 1.392 seller thật làm phần "đầu", gồm Tiki Trading (khoảng 10%), Fahasa, các official store. Phần "đuôi" khoảng 4.000 tên ghép từ token tên shop thật, tổng khoảng 5.500 seller. Mỗi seller chuyên 1–3 danh mục cấp 1. Thị phần khớp đường Lorenz của seed: top 1% giữ khoảng 34% sản phẩm, top 10% giữ khoảng 76%. Mỗi listing có khoảng 3% lần crawl ra seller rỗng (seed: chập chờn 20% cặp; giảm xuống để không phá thị phần). |
| `sellerRate` / `sellerRateCount` | Chuỗi thời gian **theo seller**: mọi sản phẩm của cùng seller cùng thời điểm thấy cùng một giá trị. Một nhóm "seller rủi ro" có rating giảm dần (dashboard 3.6). |
| giá gốc | Lognormal theo danh mục lá, khớp phân vị của seed (toàn sàn: p50 190k, p90 890k, p99 6,95 triệu). Làm tròn kiểu Tiki (x9.000, x99.000; sách thì giá bìa × % ra số lẻ trăm). Khoảng 30% sản phẩm có giảm giá vào ngày thường, mức % lấy theo phân phối seed. |
| đã bán / rating ban đầu | Theo danh mục, từ seed: 49% có sold = 0, p90 khoảng 51, p99 khoảng 2.000. 30% đã có rating (56% trong số đó là 5.0). rating_cnt / sold: p90 khoảng 0,25 |
| `description` | Ngắn: câu mở từ tên + 2–3 câu thuộc tính theo danh mục + 1 câu hướng dẫn. 3% rỗng. |
| `additionalInfo` | 5–8 cặp spec, thống nhất với brand / xuất xứ / màu / chất liệu, theo đúng dạng `key_X: value_Y`. |

### 3.4 Động thái theo thời gian

- **Giá:**
  - Seller đổi giá theo `reprice_freq`, phân phối % thay đổi lấy từ seed.
  - Khoảng 55–70% sản phẩm tham gia ngày sale, với % giảm sâu hơn.
  - **Giảm giá ảo:** khoảng 8% sản phẩm, tập trung ở một số seller. Giá gốc bị nâng 15–40% trong 7 ngày trước sale, còn giá bán gần như không đổi.
  - Có "giảm danh nghĩa" (ghi % giảm nhưng giá bán không thấp hơn) và tăng giá sau sale.
  - Đủ để dashboard 4.3–4.8 có cả 4 loại verdict.
- **Sold / rating:** như 3.1 mục 3. `productRate` = trung bình sao các review đã có, hiển thị 1 chữ số thập phân. Là null khi chưa có đánh giá.
- **SCD2:**
  - khoảng 3% đổi tên giữa kỳ;
  - khoảng 1% đổi bảo hành;
  - khoảng 0,5% đổi danh mục.
- **Hiệu chỉnh 50% không đổi:**
  - sinh lịch crawl và các sự kiện (bán, rating, đổi giá) ở dạng số trước;
  - tìm nhị phân hệ số tốc độ bán toàn cục cho tới khi tỉ lệ cặp giống hệt nằm trong 50% ± 0,5%;
  - con số thực tế (ví dụ 50,27%) được ghi vào `manifest.json`.

### 3.5 Review

- Comment crawler ghé mỗi sản phẩm có đánh giá **sau** snapshot đầu tiên của nó, nên review luôn trỏ tới sản phẩm đã có trong cơ sở dữ liệu. Khoảng 10% sản phẩm được ghé lần 2, khi đó gửi lại toàn bộ review, dùng để kiểm khóa idempotency mới.
- Số review của một lần ghé = `product_rate_cnt` tại thời điểm đó. Trung bình sao ≈ `productRate`.
- Sao theo `quality` của sản phẩm, khớp phân phối thật. Có brand chất lượng kém, nhiều 1–2 sao (dashboard 5.6).
- Thời điểm review:
  - sau ngày sản phẩm lên sàn, trước lúc crawl;
  - review cũ trải nhiều năm (dashboard 5.3);
  - `rate_time` dùng `relative_vi`;
  - `use_time` < tuổi review.
- Người dùng: khoảng 400 nghìn tài khoản với mức hoạt động Zipf.
  - Tên ghép từ tần suất họ / đệm / tên thật: có dấu, không dấu, đảo thứ tự, và tài khoản kiểu "Tài Khoản Zalo" / "Apple User" theo tỉ lệ seed.
  - Mỗi người có ngày tham gia cố định, luôn trước ngày review. `Đã viết` tăng dần.
  - Một người không review cùng một sản phẩm 2 lần, trừ 0,3% trường hợp mua lại.
- `comment`:
  - khoảng 60% rỗng;
  - phần còn lại lấy từ kho bình luận thật theo (danh mục cấp 1, số sao), đã ẩn danh: bỏ số điện thoại, email, URL, tên riêng.
- Ảnh: khoảng 13%, thời trang nhiều hơn.
- `prod_properties` theo danh mục (Màu / Size, Phiên bản, Loại bìa…), khớp màu và size của sản phẩm.

### 3.6 Định dạng CSV và ground truth

- `benchmark/data/products/part-NNN.csv.gz` (1 triệu dòng / file) và `reviews/part-NNN.csv.gz`.
  - Header và thứ tự cột = `PRODUCT_FIELDS` / `REVIEW_FIELDS`.
  - List ghi thành chuỗi JSON, null ghi thành ô rỗng.
  - **Sắp toàn cục theo `observed_at`**, kèm cột `_kafka_key` và `_dup` (đánh dấu bản gửi lặp).
- Chuỗi giá trị được sinh qua `map_product()` / `map_review()` / `csv_cell()` của `src/python/crawler/api_snapshot_crawl/snapshot_crawler.py`. Bộ sinh tạo dict dạng API của Tiki rồi gọi các hàm đã dùng thật, nên định dạng chắc chắn giống crawler. Chỉ import, không gọi mạng.
- Kiểu JSON khi gửi Kafka giống `refresh_crawler.py`: `productRate` là float, `productRateCount` là int, `sellPrice` = `0.0` khi thiếu, `ensure_ascii` theo từng crawler.
- `truth/`:
  - biến ẩn của sản phẩm và seller;
  - brand / seller chuẩn cho từng chuỗi biến thể;
  - đã bán thật;
  - nhãn giảm giá ảo.
- `manifest.json`: seed ngẫu nhiên, tham số, số đếm, checksum, tỉ lệ không đổi đạt được.
- Tất định: `np.random.default_rng([SEED, url_id])` cho từng sản phẩm, nên chia tiến trình song song vẫn ra đúng cùng dữ liệu.

### 3.7 Kiểm chứng (`dataset/validate.py` → `dataset/DATASET.md` + biểu đồ)

- **Bất biến (phải đạt 0 lỗi):**
  - sold và rate_cnt không giảm;
  - rate_cnt ≤ sold;
  - review trỏ tới sản phẩm đã có snapshot trước đó;
  - số review / lần ghé ≤ `product_rate_cnt`;
  - ngày tham gia ≤ ngày review ≤ `observed_at`;
  - khóa `(url_id, observed_at)` duy nhất, ngoài các bản `_dup`;
  - đúng 10.000.000 message, 150k sản phẩm, 100 danh mục.
- **So với seed:**
  - khoảng cách KS của giá theo danh mục;
  - đường Lorenz và Gini của seller;
  - tỉ trọng danh mục cấp 1;
  - phân phối sao, % comment rỗng;
  - tỉ lệ thay đổi theo từng trường.
- **Theo dashboard:** đường doanh thu có đỉnh ngày sale, mẫu theo thứ trong tuần, Pareto 80/20, HHI theo danh mục, đủ 4 verdict khuyến mãi.

### 3.8 Ánh xạ dashboard → đặc tính dữ liệu

| Dashboard | Đặc tính cài sẵn |
|---|---|
| 1.2 / 1.5 / 1.6 | Đỉnh ngày sale, dồn số sau sale, mẫu theo thứ trong tuần, ngày crawl hỏng (`is_reliable_day`) |
| 2.3 / 2.4 / 2.5 / 2.7 / 2.8 | Brand tập trung khác nhau theo danh mục, sản phẩm "đang lên", Pareto |
| 3.1 – 3.6 | Official khoảng 15% seller nhưng khoảng 35% doanh thu, Gini seller cao, seller rủi ro |
| 4.1 – 4.8 | Đổi giá, giảm giá ảo / danh nghĩa / thật, histogram % đổi giá |
| 5.1 – 5.7 | Phân phối sao, review nhiều năm, thâm niên reviewer, brand bị chê, rating ↔ bán |
| 6.1 – 6.8 | Sản phẩm tăng trưởng 7 ngày, nhóm A bị chê, lịch sử SCD2 |

---

## 4. Nạp Kafka một lần và cắt mức

- Topic riêng `bench_product_data_changes` và `bench_user_review`: 3 partition (giống topic thật), `retention.ms=-1`.
- `load_kafka.py` đọc CSV theo thứ tự thời gian và gửi bằng confluent-kafka với **đúng cấu hình producer của crawler** (`acks=all`, idempotence, `linger.ms=10`, snappy).
  - key = `url_id`, timestamp = `observed_at`.
  - Ghi lại throughput nạp (msg/s, MB/s) làm số đo của tầng "nguồn".
- Từ delivery report, tính offset kết thúc theo từng partition cho mỗi mức, ghi vào `data/kafka_levels.json`. Thứ tự trong một partition được giữ nhờ idempotent producer. Kiểm chéo bằng `offsets_for_times`.

## 5. Load test từng tầng

Mỗi mức chạy **toàn bộ pipeline từ bảng rỗng** trong database riêng `bench_warehouse`. Bảng được tạo bằng chính các file DDL hiện có, chạy với `-d bench_warehouse`. Database `ecommercial_warehouse` và dashboard hiện tại không bị đụng tới.

| Stage | Cách chạy | Số đo |
|---|---|---|
| **S1 Kafka → raw** (product, review chạy lần lượt) | `jobs/load_raw_*_bench.py`. Bản sao job a_raw, **chỉ khác phần I/O**: db, topic, checkpoint riêng cho mức, `maxOffsetsPerTrigger` (100k / 50k), dừng đúng tại offset của mức (lọc theo `partition` / `offset` rồi bỏ 2 cột này). Trigger 10 giây như bản thật. State store RocksDB, `shuffle.partitions=4`. | **Throughput** (dòng/s cả lượt và theo từng batch). **Consumer lag**: Σ (offset cuối của mức − offset đã xử lý) theo từng batch, ra đường "xả backlog" và thời gian xả hết. Kèm `maxOffsetsBehindLatest`. **Processing latency**: thời lượng batch p50 / p95 / p99, tách `getBatch` / `addBatch` (ghi ClickHouse) / `walCommit`. Thêm kích thước state dedup, số INSERT, số part. |
| **S2a raw → bronze, Spark** | `jobs/load_bronze_*_bench.py`. Bản sao, chỉ đổi URL db. Import `preprocessing_func` **đã deploy** trong container. Lệnh và RAM như `COMMAND_NOTE.txt`. | Thời gian tổng, dòng/s, CPU, RAM đỉnh, spill (event log qua `spark_bench/parse_eventlog.py`), số part |
| **S2b raw → bronze, SQL** | `b_bronze/sql/bronze_udf.sql` + `load_bronze_*.sql`, TRUNCATE rồi chạy 3 lần | median thời gian, dòng/s, CPU, RAM đỉnh, spill (`system.query_log`). **Parity**: hash nội dung bằng hash của bản Spark |
| **S3 silver** | 5 loader `c_silver/load_silver_*.sql`, cùng ngưỡng spill như `run_test_pipeline.sh` | Theo từng loader: thời gian, số dòng đọc / ghi, RAM, spill. Throughput = số dòng bronze / thời gian |
| **S4 gold** | `gold_ddl.sql` + `d_gold/01..11` | như S3 |
| **S5 mart** | `mart_ddl.sql` + `e_mart/01..08` | như S3 |
| **S6 phục vụ** | 43 truy vấn dashboard × 3 lần, tham số lấy từ dữ liệu như `smoke_test.py` (tái dùng `src/python/dashboard/core/sql_catalog.py`) | Latency p50 / p95 từng truy vấn |
| **End-to-end** | S1 + S2b + S3 + S4 + S5 (và biến thể có S2a) | "Độ trễ dữ liệu": từ lúc có trong Kafka tới lúc dashboard dùng được |

Thêm hai phần:
- **Kiểm thử idempotency** (chỉ ở mức 1 triệu, yêu cầu 1.4). (a) Giết job raw sau khi đã ghi một batch nhưng chưa commit, rồi chạy lại với cùng checkpoint. (b) Xóa checkpoint rồi đọc lại 100 nghìn offset. Kết quả mong đợi: raw có bản trùng, còn bronze có 0 bản trùng. Ghi lại số đếm từng bước.
- **DQ** (chỉ ở mức 10 triệu): `CLICKHOUSE_DB=bench_warehouse run_dq.sh all`. Ghi thời gian và tóm tắt PASS / WARN / FAIL.

Mọi câu SQL đều gắn `log_comment='bench|<run>|<level>|<stage>|<file>'`, để `collect_metrics.py` lấy lại từ `system.query_log` / `part_log` (TTL 7 ngày, nên phải thu ngay sau mỗi mức). Trong lúc chạy, `sampler` cứ 5 giây ghi CPU và RAM của từng container, RAM trống của Windows và dung lượng đĩa, theo cách của `spark_bench/measure_spark.sh`.

---

## 6. Cấu trúc `benchmark/`

```
benchmark/
├── README.md              # mục tiêu, phương pháp + định nghĩa số đo, môi trường, cách chạy, so sánh 5 mức (biểu đồ)
├── PLAN.md  PROGRESS.md   # bản sao kế hoạch + tiến độ / bước tiếp theo (để phiên mới tiếp tục được)
├── bench.env              # LEVELS, BENCH_DB, topic, MAX_OFFSETS_*, SQL_RUNS, SEED, MIN_FREE_MB
├── docker/                # bench-tools.dockerfile (python 3.11 + numpy/pandas/matplotlib/confluent-kafka/clickhouse-connect), bench-compose.yml (kafka-net + clickhouse-net)
├── dataset/
│   ├── DATASET.md         # thiết kế + báo cáo độ thật (biểu đồ seed so với giả lập)
│   ├── extract_seed.py    # z_kafka-data (qua kafka-dump-log, mount :ro) -> seed/
│   ├── seed/              # hồ sơ thống kê, commit được (không có tên người review)
│   ├── generate.py, gen/{catalog,schedule,dynamics,reviews,names,text,formats,calibrate}.py
│   ├── validate.py
│   └── figures/
├── data/                  # gitignore: products/, reviews/, truth/, manifest.json, kafka_levels.json
├── jobs/                  # 4 job Spark bản benchmark + bench_progress_listener.py (ghi JSONL toàn bộ progress)
├── scripts/
│   ├── lib.sh             # chq/chf (log_comment), timed, sampler, chặn khi RAM < MIN_FREE_MB, preflight md5 của file trong container
│   ├── 00_setup.sh  10_generate.sh  20_load_kafka.sh
│   ├── 30_run_level.sh <1M|3M|5M|7M|10M> [raw bronze_spark bronze_sql silver gold mart serve dq]
│   ├── 31_run_all.sh      # chạy cả 5 mức, chạy tiếp được: mỗi stage xong ghi DONE, lần sau bỏ qua
│   ├── 40_idempotency_test.sh  50_report.sh  99_cleanup.sh (có hỏi xác nhận)
│   ├── status.sh          # phase / stage nào đã DONE, job nào đang chạy, dung lượng đĩa (dùng khi mở phiên mới)
│   └── py/{load_kafka,collect_metrics,make_charts,render_report,run_dashboard_queries}.py
├── level_1M/  level_3M/  level_5M/  level_7M/  level_10M/
│   └── README.md, charts/*.png, metrics/*.csv, logs/
└── comparison/charts/*.png, summary.csv
```

**Biểu đồ của từng mức:**
- lag xả backlog (product, review);
- phân phối và thành phần thời lượng batch;
- throughput theo thời gian;
- thời gian từng stage và loader;
- Spark so với SQL ở bronze;
- CPU / RAM container, có tô màu khoảng thời gian của từng stage;
- latency dashboard.

**Biểu đồ so sánh trong README tổng:**
- throughput theo mức của từng stage;
- thời gian theo số dòng, kèm đường hồi quy, R² và thời gian / 1 triệu dòng;
- end-to-end xếp chồng theo mức;
- chồng 5 đường lag;
- p95 latency batch theo mức;
- RAM đỉnh và spill theo mức;
- Spark và SQL theo mức;
- p95 dashboard theo mức.

Trước khi viết code biểu đồ sẽ nạp skill `dataviz`. Nội dung README do `render_report.py` sinh từ số đo, phần nhận xét viết tay.

## 7. Chạy, tài nguyên, rủi ro

- Thứ tự chạy:
  1. `00_setup.sh`
  2. `10_generate.sh` (chạy 1 lần, khoảng 40–60 phút, 4 tiến trình)
  3. `20_load_kafka.sh` (chạy 1 lần, khoảng 10–20 phút)
  4. `31_run_all.sh` (khoảng 6–7 giờ cho cả 5 mức, chạy tiếp được)
  5. `50_report.sh`
- Job Spark chạy tách rời (`docker exec -d`). Wrapper trong container tự ghi thời gian, nên shell bị dừng cũng không mất kết quả. Đây là cách trong `measure_spark.sh`.
- **File job do bạn tự copy** vào `/opt/spark/work-dir/spark_job/benchmark/`. Preflight so md5 với bản local và dừng nếu lệch.
- Trong lúc đo:
  - tắt `streamlit_dashboard`, sau đó bật lại bằng `docker compose up -d --no-deps dashboard`;
  - chặn chạy nếu RAM trống của Windows < 700 MB;
  - đặt sleep = Never.
- Đĩa (E: còn khoảng 76 GB):
  - CSV gz khoảng 3 GB;
  - Kafka khoảng 5 GB;
  - `bench_warehouse` khoảng 7 GB ở mức 10 triệu;
  - RocksDB khoảng 1 GB.
  - `99_cleanup.sh` dọn sau khi xong.
- Rủi ro:
  - `kafka_1` có heap 1G trong container 1g, nên có thể bị OOM khi nạp. Cách xử lý: giảm batch của producer, hoặc dùng override heap 640m (sẽ hỏi trước khi tạo lại container).
  - State `dropDuplicates` mặc định (HDFS, trong RAM) gần như chắc chắn OOM ở 10 triệu khóa với executor 500m. Benchmark dùng RocksDB và ghi điều này thành **phát hiện**, kèm một lần chạy đối chứng với state mặc định ở mức 1 triệu.

## 8. Kiểm tra end-to-end

1. `validate.py` báo 0 lỗi bất biến. `DATASET.md` có biểu đồ seed so với giả lập.
2. Sau khi nạp Kafka: tổng offset = 10.000.000 / khoảng 660k. Các offset của mức khớp `offsets_for_times`.
3. Mỗi mức: raw = N − bản lặp bị loại trong stream. Bronze Spark và SQL giống hệt nhau (parity hash). Số dòng silver / gold / mart hợp lý. `check_test_pipeline.sql` / `check_mart.sql` chạy trên `bench_warehouse`.
4. Ở mức 10 triệu:
   - `run_dq.sh all` trên `bench_warehouse`;
   - `docker exec -e CLICKHOUSE_DB=bench_warehouse -w /app streamlit_dashboard python smoke_test.py`: 43/43 truy vấn có dữ liệu;
   - mở dashboard trỏ vào `bench_warehouse` để xem bằng mắt.
5. Kiểm thử idempotency: bronze có 0 bản trùng.
6. Sửa review key: R10 PASS trên dữ liệu test sinh lại. Job raw review chạy được từ thư mục job (đã sửa import).
7. Sửa `normalize_sold`: `parity_spark_vs_sql.py` khớp 100% gồm các ca `k` / `tr`. Ở mức 10 triệu, `bronze.sold` không giảm ở cặp snapshot nào, chỉ trừ những chỗ hiển thị bị làm tròn theo đúng kiểu Tiki.
