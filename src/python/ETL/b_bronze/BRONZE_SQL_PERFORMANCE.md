# Load bronze bằng SQL ClickHouse: bản tương đương job Spark và báo cáo hiệu năng

Ngày đo: 16/11/2026. Dữ liệu: bộ test tổng hợp trong `raw_*` (10.050.000 dòng `raw_product_snapshot` = 50k sản phẩm × 200 lần crawl + 50k dòng gửi lặp ; 525.000 dòng `raw_user_review`, 611 dòng lặp).
Số liệu thô: [`sql/bench/results/`](sql/bench/results/).

## 1. Tóm tắt

| | Job Spark (`b_bronze/*.py`) | SQL ClickHouse (`b_bronze/sql/*.sql`) |
|---|---|---|
| **product**: thời gian 10 triệu dòng | 2.719 s = 45,3 phút (bản commit) ; 2.868 s = 47,8 phút (bản đang deploy) | **132,7 s = 2,2 phút** (median 3 lần) → nhanh hơn **20,5×** |
| **review**: thời gian 525k dòng | khoảng 135–219 s (theo log executor) | **3,9 s** (median 3 lần) → nhanh hơn khoảng **34–56×** |
| Số part mới tạo trong `bronze_product_snapshot` | 10.000 (10.000 lệnh INSERT × 1.000 dòng) | **32** (1 câu `INSERT … SELECT`) |
| Spill | 16,6 GB (bản deploy) / 0 (bản commit) | **0** |
| RAM đỉnh | executor 500m + ClickHouse 543 MiB | ClickHouse **1,02 GiB** (trên 2,70 GiB cho phép) |
| **Kết quả** | — | **giống hệt**: product 10.000.000 dòng, 23/23 chỉ số khớp, `content_hash = 9980225000634678051` (trùng hash của bản Spark). Review: 524.389 dòng, 16/16 chỉ số khớp |
| Ca biên (244 chuỗi "khó") | — | **244/244 khớp** với hàm Spark thật |

Phân rã 132,7 s của loader product (mục 5.3): đọc khoảng 18 s, loại trùng khoảng 19 s, **chuẩn hoá khoảng 56 s**, ghi MergeTree khoảng 40 s. Hai hàm tốn nhất là `bronze_normalize_title` và `bronze_normalize_rating_count` (trên cột `seller_rate_cnt`). Hai hàm này chiếm 46% CPU của các hàm chuẩn hoá (mục 5.5).

> **Số đo** lấy từ 2 lần chạy `run_bench.sh` cùng ngày:
> - `20261116_195627`: quét raw, 5 cách loại trùng, loader → `ENGINE = Null`. Lần chạy này bị Claude Code dừng ở bước sau đó vì RAM của máy xuống quá thấp.
> - `20261116_223752`: các bước còn lại. Gồm loader → MergeTree 3 lần, thử `max_insert_threads=2`, chi phí từng hàm, review, so với Spark. Lần này chạy từng nhóm bước với cùng `RUN_ID`, và kiểm tra RAM giữa các nhóm.
>
> Mọi bước đều đã đo đủ số lần dự kiến.

## 2. Các file mới

Không sửa file cũ nào (job Spark, DDL, `run_test_pipeline.sh` giữ nguyên).

| File | Vai trò | Tương ứng bên Spark |
|---|---|---|
| [`sql/bronze_udf.sql`](sql/bronze_udf.sql) | 20 SQL UDF `bronze_*`: bản dịch 1-1 các hàm chuẩn hoá | `preprocessing_func/product_snapshot_norm.py`, `review_snapshot_norm.py` |
| [`sql/load_bronze_product_snapshot.sql`](sql/load_bronze_product_snapshot.sql) | `raw_product_snapshot` → `bronze_product_snapshot`: loại trùng + chuẩn hoá + ghi trong 1 câu `INSERT … SELECT` | `load_bronze_product_snapshot.py` |
| [`sql/load_bronze_review_snapshot.sql`](sql/load_bronze_review_snapshot.sql) | `raw_user_review` → `bronze_user_review` | `load_bronze_review_snapshot.py` |
| [`sql/bench/run_bench.sh`](sql/bench/run_bench.sh) | Bộ đo hiệu năng (ghi vào bảng nháp, không đụng bronze thật) | — |
| [`sql/bench/compare_with_spark.sql`](sql/bench/compare_with_spark.sql) | So kết quả SQL với bảng bronze do Spark tạo, từng cột | — |
| [`sql/bench/parity_spark_vs_sql.py`](sql/bench/parity_spark_vs_sql.py) | Đưa 244 chuỗi "khó" qua cả hàm Spark lẫn UDF, so giá trị sẽ lưu | — |
| `sql/bench/results/*` | Số đo của các lần chạy dùng trong báo cáo này | — |

## 3. Chuyển từ Spark sang SQL

### 3.1 Hàm chuẩn hoá → UDF

UDF của ClickHouse được "inline" lúc phân tích câu lệnh. Biểu thức con giống nhau chỉ tính 1 lần, nên thân hàm viết lặp lại một biểu thức cũng không tốn thêm CPU. Tên UDF = `bronze_` + tên hàm Python.

| Hàm Python (Spark) | UDF ClickHouse | Ghi chú khi dịch |
|---|---|---|
| `normalize_price` | `bronze_normalize_price` | `try_cast decimal(18,0)` → `toDecimal64OrNull(…, 0)`, > 18 chữ số → NULL như Spark |
| `normalize_discount` | `bronze_normalize_discount` | `$` của Java được mô phỏng (xem 3.2) |
| `normalize_sold` | `bronze_normalize_sold` | Từ 2026-11-28 hiểu hậu tố `k` / `tr` giống `normalize_rating_count` (`"1k"` → 1000). Parity 255/255 ca. |
| `normalize_title(lower=True)` | `bronze_normalize_title` | |
| `normalize_brand` | `bronze_normalize_brand` | `F.translate` → `translateUTF8`, chuỗi dịch được kiểm tra trùng từng byte với `_VI_ACCENTED` / `_VI_PLAIN` |
| `normalize_warranty` | `bronze_normalize_warranty` (+ `bronze_warranty_text`) | `(?iu)` → `(?i)` |
| `normalize_rating` | `bronze_normalize_rating` | |
| `normalize_rating_count` | `bronze_normalize_rating_count` (+ `bronze_rating_count_text`) | `F.round` → `bronze_round_half_up` |
| `to_hours` | `bronze_to_hours` | `when(contains…)` theo đúng thứ tự `UNIT_HOURS` → `multiIf(position…)` |
| `parse_count` | `bronze_parse_count` | lookahead `(?!\p{L})` → `(?:[^\p{L}]\|$)` |
| `parse_star_score` | `bronze_parse_star_score` | |
| `clean_comment` | `bronze_clean_comment` | |
| `clean_prod_properties` (+ `fix`) | `bronze_clean_prod_properties` (+ `bronze_fix_prod_property`) | `from_json(ArrayType(StringType))` → `JSONExtract(…, 'Array(Nullable(String))')`, `transform` → `arrayMap`, `array_distinct` → `arrayDistinct` |
| `F.lower`, `F.trim` | `lowerUTF8`, `trimBoth` | |
| `observed_at.cast("timestamp")` | `parseDateTimeBestEffortOrNull(observed_at, 'UTC')` | cắt phần lẻ giây như Spark → JDBC → `DateTime` |
| `F.current_timestamp()` | `now()` | 1 giá trị cho cả lần chạy, như Spark |
| tiện ích | `bronze_replace_invisible`, `bronze_parse_decimal`, `bronze_double_to_int32` | |

### 3.2 Khác biệt Spark (regex Java) và ClickHouse (regex RE2), và cách xử lý

Bảng này là phần "khó" của việc chuyển đổi. Mỗi dòng là một chỗ mà nếu dịch thẳng thì kết quả sẽ lệch.

| Khác biệt | Nếu dịch thẳng | Cách xử lý |
|---|---|---|
| `lower()` của ClickHouse chỉ đổi chữ ASCII | `'ĐẸP'` → `'ĐẸp'` | `lowerUTF8` |
| `\s` của Java gồm `\x0B` (tab dọc), của RE2 thì không | `'a\x0Bb'` không được gộp khoảng trắng | viết rõ `[\t\n\x0B\f\r ]` |
| RE2 không có lookahead | `parse_count` báo lỗi regex | `(?!\p{L})` → `(?:[^\p{L}]\|$)`. `extract()` chỉ lấy nhóm 1 nên việc khớp thêm 1 ký tự không đổi kết quả |
| RE2 không có cờ `(?u)` | lỗi regex | `(?iu)` → `(?i)` (RE2 vốn so chữ hoa/thường theo Unicode) |
| Trong ClickHouse, `.` khớp cả `\n` | `'["màu: đen\nxanh"]'` ra `màu: đen\nxanh` thay vì `màu: ` | thay `.` bằng `[^\n\r\x{85}\x{2028}\x{2029}]` (đúng tập ký tự `.` của Java không khớp) |
| `$` của Java khớp cả ngay trước ký tự xuống dòng **cuối** chuỗi | `'["màu: đen\n"]'` ra `màu: ` thay vì `màu: đen` | thêm `(?:\r\n\|[\n\r\x{85}\x{2028}\x{2029}])?` trước `$` |
| `round()` của ClickHouse làm tròn kiểu ngân hàng với số thực | `'1.0005k'` → 1000 thay vì 1001 | `bronze_round_half_up(x) = sign(x)·floor(\|x\|+0.5)` = HALF_UP của Spark |
| `arrayDistinct` bỏ phần tử NULL, `array_distinct` thì giữ | — | `concat_ws` của Spark cũng bỏ NULL nên chuỗi cuối giống nhau, không cần xử lý |
| Spark ghi NULL vào cột không Nullable qua JDBC → ClickHouse lưu mặc định (`''`, `0`) | — | loader ghi rõ `ifNull(…, mặc định)`. `brand_normalized` là Nullable nên giữ NULL |
| Spark parse `observed_at` không có offset theo `spark.sql.session.timeZone` = `Etc/UTC` | lệch 7 giờ nếu parse theo `Asia/Ho_Chi_Minh` | parse mặc định theo `'UTC'`. Crawler luôn gửi kèm `+07:00` nên thực tế không ảnh hưởng |
| `\b` | — | không cần xử lý: Spark 4.2 chạy Java 21, `\b` của Java ≥ 19 là ranh giới từ ASCII, giống RE2 |
| `trim()` | — | không cần xử lý: cả hai chỉ bỏ dấu cách 0x20 |

### 3.3 Loại trùng

| | Job Spark | Loader SQL |
|---|---|---|
| product | `RAW_DEDUP_QUERY` (bản commit): tìm hash `cityHash64(idempotency_key)` xuất hiện > 1 lần. Hash duy nhất đi thẳng, hash trùng thì `GROUP BY` theo key thật. Subquery tìm hash trùng được nhúng **2 lần** | Cùng logic, nhưng tập hash trùng (49.878 hash) được tính **1 lần** vào bảng `ENGINE = Set` (`bronze_product_snapshot__dup_hash`), xoá khi xong |
| review | `dropDuplicates(["idempotency_key"])` sau khi chuẩn hoá | `LIMIT 1 BY lowerUTF8(idempotency_key)` **trước** khi chuẩn hoá. Kết quả giống vì các bản trùng giống hệt nhau |

Hai cách vẫn đúng tuyệt đối dù có va chạm hash. Hai key khác nhau mà trùng `cityHash64` chỉ bị đẩy sang nhánh `GROUP BY`, ở đó gom theo key thật nên vẫn ra 2 dòng.

Bản local hiện tại của `load_bronze_product_snapshot.py` (chưa commit) so **chuỗi** `idempotency_key` thay vì hash. Kết quả giống nhau nhưng tốn bộ nhớ hơn (đo ở mục 5.4).

### 3.4 Khác biệt còn lại (đã biết, có chủ ý)

| Trường hợp | Job Spark | Loader SQL |
|---|---|---|
| Chuỗi số vượt khoảng Int32 (`sold`, `url_id`, số lượt đánh giá…) | Spark 4 bật ANSI mặc định (đã kiểm tra: `spark.sql.ansi.enabled=true`), nên job **dừng** với lỗi `CAST_OVERFLOW` / `CAST_INVALID_INPUT` | không dừng: NULL rồi lưu `0` |
| `url_id` không phải số | job dừng (ANSI) | lưu `0` |
| `observed_at` dạng lạ (`'07/10/2026'`, số Unix…) | job dừng (ANSI) | `parseDateTimeBestEffort` thoáng hơn, có thể parse được |

Không có trường hợp nào trong số này xuất hiện trong dữ liệu hiện có. Bằng chứng là job Spark đã chạy xong và kết quả hai bên trùng nhau từng dòng (mục 4).

## 4. Kiểm chứng tính đúng

### 4.1 So toàn bộ dữ liệu với bảng bronze do Spark tạo

Loader SQL ghi vào bảng nháp `bronze_*__sqlbench`. Sau đó [`compare_with_spark.sql`](sql/bench/compare_with_spark.sql) so với `bronze_product_snapshot` / `bronze_user_review` mà job Spark đã nạp ngày 14/11, theo cùng bản `preprocessing_func` (bản trong `spark_master` giống hệt bản local). Với mỗi cột, `sum(cityHash64(idempotency_key, cột))` của hai bảng phải bằng nhau. Mọi cột đều được so, trừ `ingested_at` (thời điểm chạy).

**`bronze_product_snapshot` (so fingerprint từng cột):**

| Chỉ số | SQL | Spark | |
|---|---|---|---|
| Số dòng / số key | 10.000.000 / 10.000.000 | 10.000.000 / 10.000.000 | OK |
| 20 cột (`url_id` … `observed_at`, gồm `brand_normalized` NULL) | từng hash bằng nhau | | 20/20 OK |
| `content_hash` (mọi cột) | 9980225000634678051 | 9980225000634678051 | OK, cũng trùng hash ghi trong `docs/DISK_USAGE_REPORT.md` |

**`bronze_user_review` (so fingerprint từng cột):**

| Chỉ số | SQL | Spark | |
|---|---|---|---|
| Số dòng / số key | 524.389 / 524.389 | 524.389 / 524.389 | OK |
| 13 cột (`url_id`, `user_name`, `joined_duration`, `reviewed`, `thank_received`, `star_score`, `comment`, `status`, `images_urls`, `rated_at`, `use_time`, `prod_properties`, `observed_at`) | từng hash bằng nhau | | 13/13 OK |
| `content_hash` (mọi cột) | 17847700719213934365 | 17847700719213934365 | OK |

Trước đó review còn được so bằng JOIN theo `idempotency_key`: 524.389 dòng ghép được, **0 ô lệch** trên cả 13 cột.

Hai bảng trên là kết quả của bước `compare` trong lần chạy `20261116_223752` ([`20261116_223752_compare.txt`](sql/bench/results/20261116_223752_compare.txt)). Bước này chạy đúng bản loader hiện tại, tức bản đã đổi múi giờ parse mặc định của `observed_at` sang `'UTC'` (mục 3.2).

### 4.2 Các ca biên mà dữ liệu test không có

Dữ liệu test tổng hợp chỉ có vài dạng chuỗi lặp lại. [`parity_spark_vs_sql.py`](sql/bench/parity_spark_vs_sql.py) đưa **cùng một bộ 244 chuỗi** qua hàm Python thật (Spark 4.2.0, `local[1]`) và qua UDF trên ClickHouse, rồi so **giá trị sẽ được lưu** (sau khi ép kiểu như job, NULL ở cột không Nullable thành `''` / `0`).

Bộ chuỗi gồm: chữ hoa tiếng Việt, `İ`, `ẞ`, Σ cuối từ, chữ toàn khổ, chuỗi NFD (dấu tổ hợp), emoji, ký tự vô hình (ZWSP, BOM, NBSP), tab dọc, ` `, `1.0005k` / `0.0005k` (điểm làm tròn), `1.5kg`, `3k5`, `5 triệuđồng`, JSON lỗi / rỗng / có `null` / có số / là object, giá trị có `\n` / `\r` ở cuối, `observed_at` có và không có offset.

**Kết quả: 244/244 ca khớp.** Spark báo `ansi=true, tz=Etc/UTC`.

Lệnh chạy (container Spark tạm, mount `b_bronze` chỉ đọc, không đụng `spark_master`):

```bash
MSYS_NO_PATHCONV=1 docker run --rm --network clickhouse-net -m 1g --cpus 1 -e CLICKHOUSE_PASSWORD=<pw> \
  -v "<repo>/src/python/ETL/b_bronze:/work:ro" -w /work \
  spark-custom:4.2.0-scala2.13-java21-python3-ubuntu \
  /opt/spark/bin/spark-submit --master "local[1]" --driver-memory 512m --conf spark.jars.ivy=/tmp/.ivy \
  sql/bench/parity_spark_vs_sql.py
```

## 5. Kết quả đo

### 5.1 Môi trường và cách đo

| | |
|---|---|
| ClickHouse | 26.7.35.11, container 2 CPU / 3 GiB, `max_server_memory_usage` = 2,70 GiB, `max_threads` = 2, cấu hình mặc định (không đặt ngưỡng spill) |
| Raw | `raw_product_snapshot` 10.050.000 dòng, 1,27 GiB nén. Lần chạy đầu có 89 part, lần thứ 2 còn 81 part vì ClickHouse đã merge nền ở giữa. `raw_user_review` 525.000 dòng, 29 part |
| Spark (để so) | số đo ngày 15/11 trong `docs/DISK_USAGE_REPORT.md` mục 4: 1 worker, 1 core, driver/executor 500m, cùng dữ liệu raw |
| Nguồn số đo | `system.query_log` (thời gian phía server, CPU = `UserTimeMicroseconds + SystemTimeMicroseconds`, `memory_usage`, spill = `ExternalProcessingCompressedBytesTotal`) và `system.part_log`. Mỗi câu có `log_comment = bronze_sql_bench:<RUN_ID>:<nhãn>` |
| Tách chi phí ghi | chạy cùng loader vào bảng `ENGINE = Null` (đọc + loại trùng + chuẩn hoá, bỏ dữ liệu) và vào MergeTree thật |
| Cache | chạy 1 lần quét làm nóng trước, các số sau đều là cache nóng |

File số liệu (mỗi lần chạy có `_summary.csv` tổng hợp theo nhãn, `_queries.csv` từng câu, `_wall.csv` thời gian phía client):
- `20261116_195627_*`: quét raw, loại trùng, loader → Null. Dòng `p_loader_mt` trong [`20261116_195627_summary.csv`](sql/bench/results/20261116_195627_summary.csv) có mã lỗi 394 và 7,9 triệu dòng. Đó là lần chạy bị huỷ khi bộ đo bị dừng, **không dùng**.
- `20261116_223752_*`: loader → MergeTree, `max_insert_threads`, review, so với Spark. Thêm [`_function_cost.csv`](sql/bench/results/20261116_223752_function_cost.csv) (chi phí từng hàm), [`_product_part_log.csv`](sql/bench/results/20261116_223752_product_part_log.csv) (part / merge của lần ghi cuối) và [`_compare.txt`](sql/bench/results/20261116_223752_compare.txt).
- `20261116_trial_*`: lần chạy thử → MergeTree lúc 19:44, giữ để tham khảo.

### 5.2 Loader trọn vẹn

| Loader | Đích | Số lần | Thời gian | CPU | RAM đỉnh | Spill | Ghi ra |
|---|---|---|---|---|---|---|---|
| product | **MergeTree** | 3 | **132,7 s** (132,0 – 141,8). Lần median: 5,8 s tạo Set + 127,0 s INSERT | 154 s | 1,02 GiB | 0 | 10.000.000 dòng, 32 part |
| product | `ENGINE = Null` | 3 | 92,8 s (92,3 – 100,2) | 146 s | 704 MiB | 0 | — |
| review | **MergeTree** | 3 | **3,9 s** (3,8 – 4,0) | 3,9 s | 373 MiB | 0 | 524.389 dòng, 1 part |
| review | `ENGINE = Null` | 3 | 3,1 s (3,0 – 3,2) | 3,5 s | 324 MiB | 0 | — |

- **Độ ổn định:** bước so với Spark chạy loader product thêm 1 lần nữa, cùng cấu hình, mất 123,6 s. Như vậy 4 lần ghi vào MergeTree dao động trong 123,6 – 141,8 s, khoảng ±7% quanh median. Lần chạy thử lúc 19:44 mất 153,2 s. Báo cáo dùng median của 3 lần đo chính thức.
- **Thử `max_insert_threads = 2`** (mặc định là 0, tức phần ghi chạy 1 luồng): mất 124,4 s, CPU 149 s, RAM đỉnh không đổi (1,02 GiB). Kết quả này nằm trong khoảng của 4 lần chạy mặc định, nên **không thấy cải thiện**. Nên giữ mặc định.

**So với Spark (product):**

| | Spark A: bản deploy (`dropDuplicates`) | Spark B: bản commit (`RAW_DEDUP_QUERY`) | **SQL** |
|---|---|---|---|
| Tổng thời gian | 2.868 s | 2.719 s | **132,7 s** |
| Chậm hơn SQL | 21,6× | 20,5× | 1× |
| Phía ClickHouse: INSERT | 10.035 lệnh, tổng 951 s | 10.000 lệnh, tổng 801 s | 1 lệnh, 127,0 s (đã gồm đọc + chuẩn hoá) |
| Phía ClickHouse: SELECT raw | 1.032 s, 144 MiB | 2.646 s, 543 MiB | (trong cùng câu INSERT) |
| Part mới | khoảng 10.000 | 10.000 | 32 |
| Spill | 16.632 MiB (executor, vào vhdx) | 0 | 0 |
| Dữ liệu ra | hash `9980225000634678051` | giống | **giống** |

**So với Spark (review):** job Spark review chưa được đo riêng như product. Log executor của 3 lần chạy ngày 14/11 (`docs/disk_usage/spark_spill_history.csv`) kéo dài 135 s, 219 s và 158 s, mỗi lần spill 324 MiB. Khoảng này chưa gồm thời gian khởi động driver và tải `--packages`. SQL mất 3,9 s, không spill.

### 5.3 Phân rã thời gian loader product

| Bước | Câu đo | Thời gian (median) | Phần tăng thêm | Tỉ lệ |
|---|---|---|---|---|
| Đọc 20 cột raw, 1 lượt | `p_scan` | 17,9 s | 17,9 s | 13% |
| + loại trùng (Set: quét key 1 lượt, 2 nhánh đọc lại raw) | `p_dedup_d3_set` | 37,0 s | +19,1 s | 14% |
| + chuẩn hoá 22 cột (UDF, `lowerUTF8`, parse thời gian) | `p_loader_null` | 92,8 s | **+55,8 s** | **42%** |
| + ghi MergeTree (sắp theo `(url_id, observed_at)`, nén, 32 part, merge nền chạy song song) | `p_loader_mt` | 132,7 s | **+39,9 s** | 30% |

- **Chuẩn hoá** là bước tốn nhất: 10 triệu dòng × khoảng 12 hàm có regex. Chi tiết từng hàm ở mục 5.5.
- **Ghi** đứng thứ hai. 8,07 GiB dữ liệu chưa nén thành 32 part mới, tổng 1,04 GiB, mất 27,3 s ghi part. Dữ liệu đi qua bind mount NTFS của Docker Desktop. Mỗi câu INSERT tốn khoảng 41 s CPU hệ thống (system time), tức 27% CPU của câu. Ở lần chạy cuối, ClickHouse chạy 5 lần merge nền (16,6 triệu dòng, 79,8 s), song song với câu INSERT và tranh 2 core với nó. Sau đó bảng còn 4 part.
- CPU 154 s trên 132,7 s, tức chỉ dùng khoảng 58% của 2 core. Phần còn lại là chờ ghi đĩa và chia core cho merge.
- Ba dòng đầu đo ở lần chạy `195627`, dòng cuối ở lần `223752`. Raw được merge nền từ 89 xuống 81 part giữa hai lần chạy, ảnh hưởng nhỏ tới thời gian đọc.

### 5.4 Năm cách loại trùng (product, không chuẩn hoá, `FORMAT Null`, 2 lần mỗi cách)

| Cách | Mô tả | Thời gian | CPU | RAM đỉnh | Spill | Lượt quét raw |
|---|---|---|---|---|---|---|
| — | chỉ đọc 20 cột (mốc so sánh) | 17,9 s | 17,3 s | 78 MiB | 0 | 1 |
| D1 | `RAW_DEDUP_QUERY` của job Spark **bản commit** (`cityHash64`, subquery nhúng 2 lần) | 41,9 s | 43,4 s | 535 MiB | 0 | 4 |
| D2 | job Spark **bản local chưa commit** (so chuỗi `idempotency_key`) | 63,1 s | 67,9 s | **1,55 GiB** | **1,22 GiB** | 4 |
| **D3** | **loader SQL**: tập hash trùng tính 1 lần vào bảng `Set` | **37,0 s** | 39,4 s | 610 MiB | 0 | 3 |
| D4 | `LIMIT 1 BY idempotency_key` | 23,8 s | 29,7 s | **2,26 GiB** | 0 | 1 |
| D5 | `GROUP BY idempotency_key` + `any()` mọi cột (giống `dropDuplicates`), spill từ 300 MB | 139,6 s | 211,8 s | 2,05 GiB | 2,45 GiB | 1 |

**Vì sao chọn D3 chứ không phải D4 (nhanh nhất):**
- D4 phải giữ **toàn bộ 10 triệu key** (chuỗi hex 64 ký tự) trong bộ nhớ, nên đỉnh 2,26 GiB trên 2,70 GiB cho phép. RAM tăng theo số key và không spill được. Raw chỉ cần lớn thêm khoảng 20% là câu lệnh lỗi `MEMORY_LIMIT_EXCEEDED`.
- D3 chỉ gom nhóm trên hash `UInt64`, nên mất 610 MiB, khoảng 1/4 so với D4. Phần dữ liệu lớn (các dòng) chảy qua mà không bị giữ lại. Tốn thêm 13 s, đổi lại RAM đỉnh giảm 3,8 lần.
- D3 nhanh hơn D1 khoảng 5 s (12%), vì bỏ được 1 lượt quét key.

**D2 (bản local của job Spark) kém hơn bản commit D1:** chậm hơn 50%, tốn RAM gấp 3 lần, và spill 1,22 GiB ra đĩa. GROUP BY trên chuỗi 64 ký tự vượt 50% giới hạn RAM, nên ClickHouse tự spill (`max_bytes_ratio_before_external_group_by = 0.5`, mặc định). Kết quả thì giống nhau, vì D1 vốn đã đúng tuyệt đối dù có va chạm hash (mục 3.3). **Nên giữ bản `cityHash64` khi commit job Spark.**

**D5 (giống `dropDuplicates`) chậm nhất:** 139,6 s và spill 2,45 GiB. Đây cũng là lý do bản Spark cũ spill 16,6 GB: gom nhóm trên một key gần như duy nhất thì không giảm được dòng nào.

### 5.5 Chi phí từng hàm chuẩn hoá (product, `FORMAT Null`, min của 2 lần)

Cách đo: lấy CPU của `SELECT hàm(cột) FROM raw_product_snapshot` trừ CPU của `SELECT cột FROM raw_product_snapshot`. Phần chênh là chi phí riêng của hàm trên 10.050.000 dòng.

| Cột ra | Hàm | CPU riêng | Tỉ lệ | Vì sao |
|---|---|---|---|---|
| `title` | `bronze_normalize_title` | **21,5 s** | **27%** | 3 lượt regex (ký tự vô hình, lớp Unicode `[^\p{L}\p{N}…]`, gộp khoảng trắng) + `lowerUTF8`, trên chuỗi dài trung bình 50 ký tự |
| `seller_rate_cnt` | `bronze_normalize_rating_count` | **14,3 s** | **18%** | Chuỗi dạng `'(34 đánh giá)'`, dài trung bình 13,6 ký tự. Mỗi dòng: bỏ khoảng trắng + `lowerUTF8`, rồi 2 `extract` + 1 `replaceRegexpAll` |
| `description` | `lowerUTF8` | 7,6 s | 10% | văn bản dài |
| `warranty` | `bronze_normalize_warranty` | 7,6 s | 10% | 2 regex không phân biệt hoa thường |
| `additional_info` | `lowerUTF8` | 6,6 s | 8% | văn bản dài |
| `brand_normalized` | `bronze_normalize_brand` | 3,8 s | 5% | `translateUTF8` + 3 regex |
| `product_rate_cnt` | `bronze_normalize_rating_count` | 3,1 s | 4% | Cùng hàm với `seller_rate_cnt`, nhưng chuỗi chỉ dài 2,3 ký tự (`'13'`) và 6% số dòng rỗng, nên rẻ hơn 4,6× |
| `category_tree` | `lowerUTF8` | 2,8 s | 4% | |
| 13 cột còn lại | giá, %, `sold`, rating, `lowerUTF8` chuỗi ngắn, `toInt32`, parse thời gian | 11,0 s | 14% | mỗi cột ≤ 1,7 s |
| **Tổng** | | **78,4 s** | 100% | |

- Hai hàm đầu bảng chiếm **46%** chi phí chuẩn hoá. Nếu cần tối ưu tiếp thì bắt đầu từ hai hàm này (mục 7).
- `lowerUTF8` trên 3 cột văn bản dài (`description`, `additional_info`, `category_tree`) tốn 17,0 s, tức 22%. Phần này không bỏ được vì Spark cũng hạ chữ thường các cột đó.
- Tổng 78,4 s nhỏ hơn mức tăng CPU khi thêm chuẩn hoá vào loader: `p_loader_null` 146 s trừ `p_dedup_d3_set` 39,4 s là khoảng 107 s. Khoảng 28 s chênh lệch là chi phí chung khi dựng 22 cột trong cùng một câu (ép sang kiểu của cột đích, ghép khối). Phần này không gán được cho riêng hàm nào.

### 5.6 Review: phân rã và chi phí từng hàm

| Bước | Câu đo | Thời gian (median) | Phần tăng thêm | RAM đỉnh |
|---|---|---|---|---|
| Đọc 14 cột raw | `r_scan` | 0,64 s | 0,64 s | 52 MiB |
| + loại trùng `LIMIT 1 BY lowerUTF8(idempotency_key)` (cách loader dùng) | `r_dedup_limit_by` | 0,97 s | +0,33 s | 189 MiB |
| *để so: `GROUP BY idempotency_key` + `any()` mọi cột* | `r_dedup_group_by` | *1,42 s* | | *587 MiB* |
| + chuẩn hoá 13 cột | `r_loader_null` | 3,07 s | **+2,10 s** | 324 MiB |
| + ghi MergeTree (1 part) | `r_loader_mt` | 3,92 s | +0,85 s | 373 MiB |

- Review chỉ có 525k key, nên `LIMIT 1 BY` chỉ tốn 189 MiB. Như vậy nó vừa nhanh hơn vừa ít RAM hơn `GROUP BY` (587 MiB). Với product (10 triệu key) thì khác: ở đó `LIMIT 1 BY` cần tới 2,26 GiB (D4 ở mục 5.4).
- Chi phí riêng từng hàm (CPU, tổng 2,35 s):
  - `bronze_clean_comment` 0,70 s
  - `bronze_clean_prod_properties` 0,56 s (parse JSON + `arrayMap` regex)
  - `bronze_parse_count`: 0,28 s trên `thank_received`, 0,27 s trên `reviewed`
  - `bronze_to_hours`: 0,13 s trên `rated_at`, 0,11 s trên `use_time`, 0,09 s trên `joined_duration`
  - 7 cột còn lại cộng lại 0,22 s

Số liệu: [`20261116_223752_function_cost.csv`](sql/bench/results/20261116_223752_function_cost.csv).

## 6. Vì sao SQL nhanh hơn Spark nhiều như vậy

1. **Dữ liệu không rời ClickHouse.** Job Spark đọc 10 triệu dòng qua JDBC trong **1 partition, 1 core**, chuyển thành dòng JVM, chạy regex từng dòng, rồi gửi ngược lại thành 10.000 lệnh INSERT. Theo `DISK_USAGE_REPORT.md`, riêng phần không phải INSERT của Spark đã mất khoảng 1.863 s. Loader SQL làm hết các bước đó trong 133 s.
2. **Thực thi theo cột, vector hoá, 2 luồng.** Hàm chuẩn hoá chạy trên cả khối 65 nghìn dòng mỗi lần. Kể cả quy về cùng số core, SQL dùng khoảng 154 s CPU, còn Spark tốn tới 2.719 s × 1 core.
3. **32 part thay vì 10.000 part.** 10.000 lệnh INSERT của Spark tạo 10.000 part, mỗi part phải ghi, đăng ký rồi merge lại. Riêng phía ClickHouse đã mất 801–951 s. Một câu `INSERT … SELECT` tạo các block khoảng 256 MiB, tức 32 part.
4. **Không spill, không shuffle.** Loại trùng chỉ gom 49.878 key bị trùng.

Spark vẫn có chỗ đứng khi phải chạy logic không viết được bằng SQL, hoặc khi dữ liệu không nằm sẵn trong ClickHouse. Với b_bronze hiện nay (raw đã ở ClickHouse, mọi hàm đều dịch được sang SQL), SQL rẻ hơn hẳn.

## 7. Hạn chế, việc còn lại, khuyến nghị

| # | Nội dung |
|---|---|
| 1 | **Đo trên máy dev đang chạy nhiều thứ khác.** WSL có 7,6 GB, RAM trống của Windows lúc đo chỉ còn 1,5–1,9 GB. Lần đo đầu bị dừng vì RAM. Phần còn lại được đo bằng cách chạy từng nhóm bước với cùng `RUN_ID` (mục 8). Sai số giữa các lần chạy khoảng ±7%, rất nhỏ so với mức chênh 20× giữa SQL và Spark |
| 2 | **Chế độ APPEND** giống Spark. Chạy lại mà không `TRUNCATE` sẽ nhân đôi bronze. Muốn nạp tăng dần và idempotent (yêu cầu của `TEACHER_NOTE.md`), có thể lọc thêm `cityHash64(idempotency_key) NOT IN (SELECT cityHash64(idempotency_key) FROM bronze_product_snapshot)` theo đúng kiểu bảng `Set`. Phần này chưa làm, chưa đo |
| 3 | **RAM khi raw lớn lên.** Loader product đạt đỉnh 1,02 GiB với 10 triệu dòng. Phần tăng theo dữ liệu chủ yếu là tập hash khi dò trùng (khoảng 610 MiB / 10 triệu dòng). Khi chạy qua `chf` của `run_test_pipeline.sh`, các ngưỡng spill 300 MB được áp tự động |
| 4 | **Giữ hai bản đồng bộ.** Mỗi lần sửa `preprocessing_func/*.py` phải sửa `bronze_udf.sql` theo, rồi chạy lại `parity_spark_vs_sql.py` (thêm ca vào `CASES` nếu có nhánh mới) |
| 5 | **Khác biệt có chủ ý** ở mục 3.4: chuỗi số tràn Int32 / `url_id` không phải số → Spark dừng job (ANSI), SQL lưu `0` |
| 6 | **Bản local của `load_bronze_product_snapshot.py`** (so chuỗi key) chậm hơn và tốn RAM hơn bản commit (mục 5.4). Nên giữ `cityHash64` |
| 7 | UDF `bronze_*` là đối tượng toàn server (giống `dq_*`, `mart_*`), đã cài sẵn trên `clickhouse_server` |
| 8 | **Nếu cần nhanh hơn nữa**, chỗ nên sửa trước là `bronze_normalize_title` và `bronze_normalize_rating_count`, chiếm 46% CPU chuẩn hoá (mục 5.5). Ví dụ: chỉ chạy `extract` hậu tố `tr` / `k` khi `position()` thấy có hậu tố đó, và gộp 2 regex của title làm 1. Chưa làm vì mọi thay đổi phải giữ khớp 1-1 với Spark, rồi chạy lại `parity_spark_vs_sql.py` và `compare_with_spark.sql`. `max_insert_threads=2` đã thử và không giúp gì (mục 5.2) |

## 8. Cách chạy

```bash
CH="docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> -d ecommercial_warehouse --multiquery"

# 1 lần: cài UDF (CREATE OR REPLACE, chạy lại thoải mái)
$CH < src/python/ETL/b_bronze/sql/bronze_udf.sql

# nạp bronze (APPEND như job Spark: TRUNCATE trước nếu muốn dựng lại toàn bộ)
$CH -q "TRUNCATE TABLE bronze_product_snapshot"; $CH < src/python/ETL/b_bronze/sql/load_bronze_product_snapshot.sql
$CH -q "TRUNCATE TABLE bronze_user_review";      $CH < src/python/ETL/b_bronze/sql/load_bronze_review_snapshot.sql

# đo lại hiệu năng + so với bronze của Spark (không đụng bronze thật)
bash src/python/ETL/b_bronze/sql/bench/run_bench.sh                 # RUNS=3 REPS=2, khoảng 30 phút
RUNS=1 REPS=1 bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # nhanh
STAGES="loader_mt fn review" bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # chỉ vài bước
#   các bước: dedup loader_null loader_mt threads fn review compare
# máy ít RAM: chạy từng nhóm bước, ghi chung 1 bộ kết quả (wall.csv nối thêm, summary.csv xuất lại sau mỗi lần)
RUN_ID=20261116_223752 STAGES="loader_mt" bash src/python/ETL/b_bronze/sql/bench/run_bench.sh
RUN_ID=20261116_223752 STAGES="threads fn" bash src/python/ETL/b_bronze/sql/bench/run_bench.sh
REPORT_ONLY=<RUN_ID> bash src/python/ETL/b_bronze/sql/bench/run_bench.sh   # chỉ xuất lại số đo từ query_log
```

Muốn dùng trong `run_test_pipeline.sh`, chỉ cần thay 2 lệnh `run_spark` của `step_bronze` bằng hai lệnh `chf` ở trên (tôi chưa sửa file đó).
