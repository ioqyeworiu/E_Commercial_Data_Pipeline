# Dữ liệu đến muộn ở tầng raw (`f_late_data`)

Thư mục này xử lý **riêng** những dòng raw đến muộn, toàn bộ bằng SQL ClickHouse. Nó đi cùng loader bronze theo ngày ở `b_bronze/sql/daily/`. Hai luồng chia nhau tầng raw, và mỗi dòng raw được nạp vào bronze đúng một lần.

## 1. Định nghĩa

Một dòng raw là **đến muộn** khi:

```
toDate(ingested_at) > ngày quan sát
```

- `ingested_at` là lúc ClickHouse nhận dòng (job Spark raw ghi `current_timestamp`), kiểu `DateTime('Asia/Ho_Chi_Minh')`. Raw được partition theo `toDate(ingested_at)`.
- **Ngày quan sát** là `bronze_observed_date(observed_at)`. Hàm đọc `observed_at` giống hệt cột `observed_at` của bronze (`parseDateTimeBestEffortOrNull(observed_at, 'UTC')`; crawler luôn gửi kèm `+07:00`), rồi lấy ngày theo giờ Việt Nam.
- `observed_at` không đọc được thì dòng **không** bị tính là muộn và đi luồng đúng hạn. Bronze lưu các dòng này với mốc `1970-01-01`, giống loader toàn phần.
- Hai hàm `bronze_observed_date` và `bronze_is_late` nằm ở cuối `b_bronze/sql/bronze_udf.sql`, và cả hai luồng dùng chung chúng.

Ví dụ: dòng crawl lúc `2026-10-20T23:59:10+07:00` mà ClickHouse nhận lúc `2026-10-21 00:00:55` là dòng muộn 1 ngày của ngày ingest 21/10. Nó thuộc ngày quan sát 20/10, là ngày mà fact theo ngày (F1/F2) và các mart có thể đã tính xong.

## 2. Cột `processed_at` trên raw

`raw_product_snapshot` và `raw_user_review` có thêm cột `processed_at Nullable(DateTime('Asia/Ho_Chi_Minh')) DEFAULT NULL`:

| Giá trị | Ý nghĩa |
|---|---|
| `NULL` | Dòng chưa vào bronze. |
| một thời điểm | Lúc dòng được nạp vào bronze. Giá trị này bằng `bronze.ingested_at` của dòng tương ứng, nên đối chiếu được raw với bronze theo key. |

- Job Spark raw streaming không phải sửa: JDBC append ghi theo tên cột, nên dòng mới tự nhận `NULL`.
- Bảng đã tạo từ trước được thêm cột bằng `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`. Lệnh này có trong `00_late_setup.sql`, trong loader ngày, và trong comment ở `raw_ddl.sql`.

## 3. Luồng xử lý một ngày ingest D

```
                          raw_* , partition toDate(ingested_at) = D , processed_at IS NULL
                                          │
                 ┌────────────────────────┴─────────────────────────┐
         NOT bronze_is_late                                    bronze_is_late
                 │                                                   │
   b_bronze/sql/daily/load_bronze_*_daily.sql          f_late_data (luồng riêng)
   1. chép vào bronze_*__day_stage                     01. chép vào late_raw_*   (cấu trúc = raw)
   2. stage -> bronze_*                                02. late_raw_* -> bronze_*
   3. gán raw.processed_at                             03. gán raw.processed_at
   4. kiểm tra, TRUNCATE stage                         04. kiểm tra, ghi late_data_log, TRUNCATE late_raw_*
```

- Hai luồng **không giao nhau**: một dòng hoặc muộn hoặc không. Cả hai cùng chỉ lấy `processed_at IS NULL`, nên chạy luồng nào trước cũng được.
- Mỗi lần chạy một ngày lấy `processed_at = now('Asia/Ho_Chi_Minh')` đúng một lần. Giá trị này được ghi vào cả `bronze.ingested_at` lẫn `raw.processed_at`.
- Ánh xạ cột và các hàm chuẩn hóa giống hệt loader toàn phần `b_bronze/sql/load_bronze_*.sql`. Kết quả nạp theo ngày vì vậy khớp với nạp toàn phần, chỉ khác `ingested_at`.

### Các file

| File | Việc |
|---|---|
| `00_late_setup.sql` | Thêm cột `processed_at` cho raw. Tạo `late_raw_product_snapshot` và `late_raw_user_review` (`CREATE TABLE ... AS raw_*`), 2 bảng stage của loader ngày, và bảng `late_data_log`. |
| `01_detect_late_data.sql` | `{run_date}`: chép dòng muộn chưa xử lý của partition D vào `late_raw_*`, rồi in kết quả phát hiện theo ngày quan sát (số dòng, số key, độ trễ nhỏ nhất và lớn nhất). |
| `02_load_late_to_bronze.sql` | `{processed_at}`: đọc `late_raw_*`, loại trùng (`LIMIT 1 BY key`), bỏ key đã có trong bronze, ghi vào bronze. |
| `03_mark_processed.sql` | `{run_date, processed_at}`: lightweight `UPDATE raw_* SET processed_at` cho đúng các key trong `late_raw_*` (mục 7: vì sao không dùng `ALTER TABLE ... UPDATE`). |
| `04_log_and_cleanup.sql` | Kiểm tra bằng `throwIf` rằng mọi key đã vào bronze và mọi dòng raw tương ứng đã có `processed_at`. Đạt thì ghi `late_data_log` rồi `TRUNCATE late_raw_*`. |
| `status_late_data.sql` | Chỉ đọc: tình trạng theo ngày ingest, các bảng tạm còn dòng, và lịch sử trong `late_data_log`. |
| `run_late_data.sh` | Chạy các bước trên (mục 5). |
| `test/inject_late_rows.sql` | Chèn dòng muộn 1–3 ngày vào bộ dữ liệu test để kiểm tra. |
| `../b_bronze/sql/daily/load_bronze_*_daily.sql` | Luồng đúng hạn. |

## 4. Các bảng

**`late_raw_product_snapshot`, `late_raw_user_review`**: bảng tạm, cấu trúc giống hệt raw (cùng cột, gồm cả `processed_at`, cùng engine, `PARTITION BY` và `ORDER BY`). Mỗi lần chúng chỉ chứa dữ liệu muộn của **một** ngày ingest. Xử lý xong thì `TRUNCATE` (không bao giờ `DROP`), rồi bảng nằm chờ đợt dữ liệu muộn tiếp theo.

**`bronze_product_snapshot__day_stage`, `bronze_user_review__day_stage`**: stage của loader ngày, cũng giống raw. Stage chốt cố định tập dòng của lần chạy, để dòng nào tới raw trong lúc job đang chạy sẽ không bị gán `processed_at` mà chưa vào bronze. Xử lý xong thì `TRUNCATE`.

**`late_data_log`**: mỗi dòng ứng với một bảng raw, một ngày ingest và một ngày quan sát trong một lần xử lý.

| Cột | Ý nghĩa |
|---|---|
| `table_name` | `raw_product_snapshot` hoặc `raw_user_review` |
| `ingest_date` | Ngày ClickHouse nhận dòng, cũng là ngày được chạy |
| `observed_date` | Ngày quan sát của dòng muộn, tức ngày mà silver, gold và mart cần dựng lại |
| `late_days` | `ingest_date - observed_date` |
| `late_rows`, `late_keys` | Số dòng muộn (kể cả bản trùng) và số `idempotency_key` khác nhau |
| `inserted_keys` | Số key lần này mới ghi vào bronze |
| `already_in_bronze` | Số key đã có trong bronze từ trước: Kafka gửi lại muộn, chạy lại sau lỗi, hoặc đã nạp toàn phần |
| `min_late_seconds`, `max_late_seconds` | `ingested_at - observed_at`, tính bằng giây |
| `processed_at` | Bằng `raw.processed_at` và `bronze.ingested_at` của lần xử lý |
| `logged_at` | Lúc ghi log |

## 5. Cách chạy

Chạy từ gốc repo, trong Git Bash. Container `clickhouse_server` phải đang chạy.

```bash
bash src/python/ETL/f_late_data/run_late_data.sh setup                       # 1 lần: UDF, cột, bảng
bash src/python/ETL/f_late_data/run_late_data.sh day 2026-11-01              # bronze đúng hạn + dữ liệu muộn của 1 ngày
bash src/python/ETL/f_late_data/run_late_data.sh range 2026-10-08 2026-11-15 # nhiều ngày liên tiếp
bash src/python/ETL/f_late_data/run_late_data.sh backfill                    # mọi ngày ingest còn dòng processed_at IS NULL
bash src/python/ETL/f_late_data/run_late_data.sh late 2026-11-01             # chỉ luồng dữ liệu muộn
bash src/python/ETL/f_late_data/run_late_data.sh bronze 2026-11-01           # chỉ luồng đúng hạn
bash src/python/ETL/f_late_data/run_late_data.sh status                      # tình trạng + lịch sử
bash src/python/ETL/f_late_data/run_late_data.sh reset                       # processed_at = NULL, TRUNCATE bảng tạm
```

Mỗi file SQL cũng chạy được riêng bằng `clickhouse-client --param_run_date=... --param_processed_at='YYYY-MM-DD hh:mm:ss'`. Cách gọi có ở đầu từng file.

Chạy hằng ngày: sau khi một ngày kết thúc, chạy `day <ngày vừa xong>`. Dòng muộn của các ngày trước nằm trong partition của ngày này và được luồng muộn nhặt ra. Chạy `day` cho ngày hôm nay cũng được: dòng tới sau lần chạy vẫn giữ `NULL` và sẽ được lần chạy sau xử lý.

## 6. Vì sao không nạp trùng

| Tình huống | Điều gì ngăn trùng |
|---|---|
| Chạy lại cùng một ngày | Dòng đã có `processed_at` không được chọn lại |
| Lỗi giữa bước ghi bronze và bước gán `processed_at` | Bước ghi bronze bỏ các key đã có trong bronze (chỉ dò các key của bảng tạm, lọc theo `url_id` là khóa chính của bronze) |
| Kafka gửi lại một dòng vào ngày sau (cùng key) | Với snapshot, bản gửi lại là dòng muộn và luồng muộn thấy key đã có trong bronze. Với review, lần crawl lại cùng review là dòng đúng hạn và loader ngày thấy key đã có. Cả hai trường hợp đều chỉ gán `processed_at` |
| Bản trùng trong cùng một ngày | `LIMIT 1 BY idempotency_key`, giống loader toàn phần |
| Bảng tạm còn dòng của ngày khác (lần trước dừng giữa chừng) | Bước đầu dừng bằng `throwIf`. `day`, `range` và `backfill` tự chạy trước những ngày còn dở |

Bước 4 của cả hai luồng chỉ `TRUNCATE` khi kiểm tra đạt. Nếu không đạt, bảng tạm giữ nguyên để chạy lại.

## 7. Lưu ý

- **Chỉ loader SQL theo ngày và `f_late_data` gán `processed_at`.** Nếu nạp bronze bằng job Spark `load_bronze_*.py` hoặc loader toàn phần `b_bronze/sql/load_bronze_*.sql`, `processed_at` không đổi. Sau đó chạy `backfill` cũng không nạp trùng, chỉ gán `processed_at`, vì các key đã có trong bronze.
- **Sau khi TRUNCATE bronze**, ví dụ `run_test_pipeline.sh bronze`, phải chạy `run_late_data.sh reset`. Nếu không, raw vẫn báo "đã xử lý" cho những dòng không còn trong bronze.
- **Tầng sau:** silver, gold và mart vẫn dựng lại toàn bộ từ bronze, nên dòng muộn có mặt ở lần dựng lại kế tiếp. Cột `observed_date` trong `late_data_log` cho biết những ngày quan sát nào đã thay đổi.
- **Gán `processed_at` bằng lightweight `UPDATE`, không dùng `ALTER TABLE ... UPDATE`.** Mutation `ALTER ... UPDATE` viết lại **mọi** part của bảng, kể cả khi có `IN PARTITION`. Trên bind mount Windows việc này tốn khoảng 0,3–0,45 s cho mỗi part: 31–37 s cho `raw_product_snapshot` (81 part) và 10 s cho `raw_user_review` (29 part), tức 105 s cho một ngày. Chi phí còn tăng theo số partition của raw. Lightweight `UPDATE` chỉ ghi một *patch part* chứa các dòng được gán, khoảng 0,1 s, nên một ngày còn khoảng 16 s. Nó cần setting `enable_block_number_column = 1, enable_block_offset_column = 1` trên raw, được bật trong `raw_ddl.sql`, `00_late_setup.sql` và loader ngày. Muốn tắt thì chạy `MODIFY SETTING ... = 0`, dữ liệu không đổi. Patch part được áp dụng khi đọc và gộp hẳn vào part khi ClickHouse merge. `reset` vẫn dùng `ALTER TABLE ... UPDATE`, vì nó cập nhật cả bảng một lần.
- **Chạy lại sau lỗi với `processed_at` mới:** những dòng đã vào bronze ở lần lỗi giữ `bronze.ingested_at` cũ, còn raw nhận `processed_at` mới. Log tính chúng vào `already_in_bronze`.
- **Lỗi `filesystem error: in rename: Permission denied` (code 1001).** Trên bind mount Windows, ClickHouse đôi khi không đổi tên được part vừa ghi, từ `tmp_insert_*` sang tên part chính thức. Lỗi kéo dài khoảng 1–2 phút rồi tự hết. Khi đo, lỗi này xảy ra 2 lần liền ở bước INSERT bronze của ngày 2026-11-02 (sau 26 ngày chạy êm); một phút sau chạy lại thì qua. Vì lần INSERT lỗi không ghi được gì, stage vẫn còn dòng của ngày đó. Do đó `day`, `range` và `backfill` thử lại cả ngày (mặc định 3 lần, cách nhau 30 s; chỉnh bằng `LATE_RETRIES` và `LATE_RETRY_WAIT`) rồi mới dừng. Thư mục `tmp_insert_*` còn sót lại được ClickHouse tự dọn khi khởi động lại hoặc sau `temporary_directories_lifetime` (mặc định 1 ngày).

## 8. Kiểm tra

Các bước kiểm tra:

1. Trên bộ test 10M dòng: `setup`, nạp toàn phần `load_bronze_product_snapshot.sql` rồi lưu checksum bronze. Sau đó TRUNCATE bronze, `reset`, `backfill`, và so checksum (count, `uniqExact(key)`, tổng hash các cột trừ `ingested_at`).
2. Sau `backfill`: không còn `processed_at IS NULL`, `processed_at = bronze.ingested_at` khi nối theo key, tổng `late_rows` trong log khớp với số dòng `bronze_is_late` đếm trực tiếp trên raw, và mọi bảng tạm đều rỗng.
3. Chạy lại `day D` cho ra 0 dòng phát hiện và 0 dòng nạp.
4. Chạy `test/inject_late_rows.sql` rồi `backfill`: log có `late_days` từ 1 đến 3, `inserted_keys` lớn hơn 0 cho dòng mới, `already_in_bronze` lớn hơn 0 cho dòng Kafka gửi lại.
5. `run_dq.sh raw bronze cross` không có FAIL mới.

### Kết quả (2026-12-01, ClickHouse 26.7, bộ test 10.050.000 dòng snapshot + 525.000 dòng review, 37 ngày ingest)

**1. Nạp theo ngày cho ra bronze giống hệt nạp toàn phần.** Checksum ở đây là count, `uniqExact(key)` và tổng `cityHash64` mọi cột trừ `ingested_at`.

| Bảng | Nạp toàn phần | `reset` + `backfill` theo ngày |
|---|---|---|
| `bronze_product_snapshot` | 10.000.000 / 10.000.000 / 9980225000634678051 | 10.000.000 / 10.000.000 / 9980225000634678051 |
| `bronze_user_review` | 524.389 / 524.389 / 17847700719213934365 | 524.389 / 524.389 / 17847700719213934365 |

Thời gian:
- Backfill 37 ngày mất khoảng 12 phút, tức 2–32 s mỗi ngày, trung bình khoảng 19 s.
- Thời gian mỗi ngày tăng dần theo kích thước bronze: 13 s ở ngày đầu, 20–30 s ở các ngày cuối.
- `reset` (mutation trên cả raw) mất 41 s.
- Lần chạy đầu dừng ở ngày 2026-11-02 vì lỗi `rename: Permission denied` (xem mục 7). Chạy lại thì backfill tự làm tiếp từ đúng ngày đó, và checksum vẫn khớp.

**2. Sau `backfill`:**
- Raw còn 0 dòng `processed_at IS NULL`.
- Khi nối theo key: 0 key thiếu trong bronze, 0 key bronze không có trong raw, 0 key trùng trong bronze, 0 key có `processed_at` đầu tiên ≠ `bronze.ingested_at`.
- `late_data_log` khớp đúng với số đếm trực tiếp `bronze_is_late` trên raw: snapshot 7.419 dòng / 7.392 key, review 386 / 386. Đây là dòng crawl sát nửa đêm, muộn 1 ngày, nằm ở 36 và 26 ngày ingest.
- 4 bảng tạm đều rỗng.

**3. Chạy lại `day 2026-11-05`:** stage 0 dòng, "không có dòng đến muộn chưa xử lý", bronze và log không đổi. Mất 4 s.

**4. `test/inject_late_rows.sql` rồi `backfill`.** Số dự kiến được tính trước khi chạy và khớp hoàn toàn. Đây là lần chạy với bản script đã sửa (37 ngày, 206 s); xem mục 6 để biết vì sao phải chèn lại.

| Bảng | Dòng chèn | Key | Dự kiến mới / đã có | Log `inserted_keys` / `already_in_bronze` | `late_days` |
|---|---|---|---|---|---|
| `raw_product_snapshot` | 1.943 | 1.938 | 1.455 / 483 | 1.455 / 483 | 1, 2, 3 (636 / 636 / 671 dòng) |
| `raw_user_review` | 286 | 286 | 0 / 286 | 0 / 286 | 1, 2, 3 (96 / 99 / 91 dòng) |

Bronze tăng đúng 1.455 dòng (lên 10.001.455). Không có key trùng, không có hai dòng nào cùng `(url_id, observed_at)`, và mọi dòng chèn đều đã được gán `processed_at`.

**5. `run_dq.sh raw bronze cross`** (so với lần chạy `dq_20261114_224922`). Không có FAIL nào do `f_late_data`:
- `X01b` chuyển PASS → FAIL ở 35 ngày. Nguyên nhân là silver chưa được dựng lại: bronze nhiều hơn `silver_snapshot` đúng 1.455 dòng của bước 4. 35 ngày đó cũng chính là các `observed_date` có `inserted_keys > 0` trong `late_data_log`. Hết FAIL khi dựng lại silver.
- `R07` (trùng key, nội dung giống hệt) tăng đúng 483 + 5 dòng snapshot và 286 dòng review. Đây là các bản "Kafka gửi lại" của bước 4.
- `R10` review chuyển PASS → FAIL 100%. Không liên quan đến `f_late_data`: check đã đổi sang công thức khóa review mới (theo nội dung), trong khi `raw_user_review` trên server vẫn sinh bằng công thức cũ `(url_id, observed_at)`. 525.286/525.286 dòng khớp công thức cũ.
- `R02` (độ tươi) chuyển WARN → FAIL chỉ vì thời gian trôi qua: dữ liệu test dừng ở 2026-11-12.
- `B05` đổi giữa hai dòng "brand_normalized NULL" và "hàng không thương hiệu". Thay đổi này đã có trong checksum của lần nạp toàn phần, nên đến từ `bronze_udf.sql` hiện tại chứ không phải loader theo ngày.

**6. Dựng lại silver → gold → mart.** Dùng `run_test_pipeline.sh silver gold mart check`, thêm `load_silver_name_alias.sql`, không chạy lại bronze. Lần dựng đầu tìm ra 2 vấn đề, đều không thuộc luồng `f_late_data`. Cả hai đã được sửa rồi dựng lại.

- **Bộ chèn thử sai.** Bản đầu của `test/inject_late_rows.sql` tạo dòng mới bằng cách chỉ cộng 1 micro giây vào `observed_at`. Bronze lưu `observed_at` theo giây, nên mỗi dòng trong 1.455 dòng "mới" trùng `(url_id, observed_at)` với dòng gốc, nội dung giống hệt. Ảnh hưởng:
  - bronze giữ cả hai dòng vì key khác nhau, giống hệt loader toàn phần;
  - `silver_snapshot` thừa 1.455 dòng;
  - gold gộp lại nhờ `ReplacingMergeTree` + `FINAL`;
  - DQ `X01c` FAIL ở 35 ngày.

  **Cách sửa:** script bây giờ lệch giây, `(giây + 30) % 60`, trong cùng phút nên ngày quan sát giữ nguyên. Các dòng chèn cũ được gỡ ra theo thứ tự:
  1. bronze: theo `ingested_at` của lần chạy chèn (đúng 1.455 key);
  2. raw: theo mốc `_block_number`;
  3. `late_data_log`: 179 dòng của lần chạy đó.

  Sau khi gỡ, checksum bronze trùng lại số của lần nạp toàn phần. Sau đó chèn lại bằng script đã sửa và chạy `backfill`. Kết quả ở mục 4.
- **Lỗi có sẵn ở silver.** Các loader dimension lấy `rank() OVER (PARTITION BY sk ORDER BY observed_at DESC) = 1`. Hai dòng bronze cùng SK và cùng giây sẽ cùng hạng 1, nên SK bị chèn 2 lần. Từ lần dựng 14/11 đã có 51 dòng trùng ở `silver_seller` và 1 ở `silver_brand`, cộng thêm 7 + 32 dòng do bộ chèn sai.

  **Cách sửa:** 4 loader `c_silver/load_silver_{product,brand,seller,category}.sql` dùng `row_number() OVER (PARTITION BY sk ORDER BY observed_at DESC, idempotency_key)`. `idempotency_key` phá hòa nên kết quả tất định. Mỗi loader silver chậm thêm vài giây (13–30 s, trước là 7–23 s).

Kết quả sau khi sửa và dựng lại:
- **Silver:** không còn SK trùng. `silver_brand` 5.849, `silver_seller` 205.655, `silver_product` 51.479, `silver_category` 126, `silver_snapshot` 10.001.455 = F1 `FINAL`. Entity resolution không đổi: 3.723 tên brand, 1.442 alias; 7.733 tên seller.
- **Kiểm tra:** `check_test_pipeline.sql` và `check_mart.sql` đều đạt. Khóa fact có đủ trong dim, mart khớp gold, grain không trùng, F2 không giảm.
- **Dòng muộn ở gold:** mọi dòng muộn có trong `gold_fact_product_snapshot` và nằm ở **ngày quan sát**, không nằm ở ngày ingest (7.419 dòng tự nhiên, 1.943 dòng chèn).
- **Mart:** số bán, số sản phẩm-ngày và số lần đổi giá không đổi. Doanh thu lệch −213.667 ₫ trên tổng 30.273 tỷ ₫, ở 16 ngày, vì `revenue_est` = số bán × giá **trung bình** trong ngày và snapshot muộn mới tham gia vào giá trung bình. `mart_price_discount_daily` bớt 1 ô (1 sản phẩm-ngày đổi nhóm giảm giá). Đây đúng là dữ liệu muộn đi tới mart.
- **DQ `run_dq.sh all` (`dq_fix_20261201_123539`):** 6 FAIL, so với 14 ở lần dựng đầu và 7 ngày 14/11.
  - `S01` (brand, product, seller, snapshot), `S04d` (brand, product, seller) và `X01c` chuyển sang PASS.
  - Còn lại các FAIL không liên quan:
    - `B10d` và `R01`: do bộ sinh test;
    - `R02` ×2: độ tươi;
    - `R10` review: raw chưa sinh lại theo khóa review mới;
    - `S02a`: 1.479 sản phẩm có 2 version `is_current`, vì bước đóng version SCD2 trong `load_silver_product.sql` còn bị comment.
- **Lỗi `rename: Permission denied` (mục 7) xảy ra thêm 2 lần**, ở `08_load_gold_fact_product_daily.sql` (INSERT) và ở `REPLACE PARTITION` của mart. Chạy lại thì qua. `run_test_pipeline.sh` không tự thử lại.
