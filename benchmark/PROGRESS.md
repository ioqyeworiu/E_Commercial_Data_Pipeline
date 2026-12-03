# PROGRESS — benchmark load test

> Phiên mới: đọc file này → `PLAN.md` → chạy `bash benchmark/scripts/status.sh` (khi đã có) → làm tiếp "Bước tiếp theo".
> Không đọc lại log thô / file lớn; đọc `summary.csv` và 40 dòng cuối log.

## Phase

| Phase | Nội dung | Trạng thái |
|---|---|---|
| P0 | Sửa tại chỗ: khóa review + `normalize_sold` + `.gitignore` | ✅ 2026-11-28 |
| P1 | `bench_tools` image + `extract_seed.py` → `dataset/seed/` | ✅ 2026-11-28 |
| P2 | Bộ sinh: catalog + lịch crawl + định dạng (`--scale 0.01`) | ✅ 2026-11-28 |
| P3 | Bộ sinh: động thái + review + hiệu chỉnh 50% | ✅ 2026-11-29 (10%: 0 lỗi, không đổi 49,78%, review −2,1%) |
| P4 | `validate.py` + `DATASET.md` + biểu đồ | ✅ 2026-11-29 (bản đầy đủ: 0 lỗi bất biến) |
| P5 | Sinh đầy đủ 10M → validate → `load_kafka.py` | ✅ 29/11 (Kafka: 10M + 642.274 review, 6 mức 100k…10M ; validate lại: 0 lỗi, chỉ số thứ 0.99/0.95/0.95/0.98/1.00/1.04/1.08) |
| P6 | Job Spark bench + `30_run_level.sh`, thử 100k | ✅ 29/11 (lượt `t0`: mọi stage exit 0, PARITY OK, 43 truy vấn 0 lỗi) |
| P7 | collect_metrics / make_charts / render_report | ✅ 29/11 (`level_100k/README.md` + 8 biểu đồ ; `--compare`/`--index` chạy được ; README tổng có phần cố định) |
| P8 | Chạy 1M→10M, idempotency, DQ, README tổng | ✅ 29/11 (r1 08:12–12:04, 5 mức PARITY OK ; DQ 10M ; smoke test 43/43 ; `50_report.sh` + nhận xét README tổng / từng mức ; kafka_1 đã trả heap 1G). Còn: dọn (chờ bạn) |
| o1 | Thử 5 cách tăng tốc loader Spark (02/12, DB `bench_opt`) | ✅ chạy xong 5 mức + mốc R0 10M, báo cáo mục 7 từng mức + 5.3b |

## ✅ Lượt o1 (02/12): thử 5 cách tăng tốc loader Spark — xong 21:34
Kế hoạch: `C:/Users/pmqua/.claude/plans/floating-sauteeing-stearns-of-71c4aa1a-aa07-4d30-ba55-78a55ef86fc7.md`.
Cách 4 = bật RocksDB **changelog checkpointing** (bạn chọn, KHÔNG dùng named volume).
- ✅ Code (chỉ trong `benchmark/`):
  - `jobs/load_raw_bench.py`: cờ `--changelog`, `--no-dedup`, `--min-partitions` (mặc định tắt = r1) ;
  - `jobs/load_bronze_bench.py`: `--batchsize`, `--partitions` (vá DataFrameReader/Writer trước khi exec job đã deploy) ;
  - `scripts/lib_stage.sh` (tách từ `30_run_level.sh`, hành vi không đổi), `scripts/32_run_opt.sh`, `scripts/33_run_opt_all.sh` ;
  - `scripts/py/{eventlog_tasks,collect_opt}.py` (chạy bằng python conda của máy, cần zstandard),
    `make_charts.py --opt`, `render_report.py --opt / --opt-index` (mục 7 cuối README mức ; bảng ở README tổng mục 5.3b) ;
  - `99_cleanup.sh`: thêm DROP `bench_opt`.
- ✅ Hạ tầng 02/12 08:30: kafka_1 bật lại với override heap 512m (giống r1 ; trước đó exit 1 do SIGTERM lúc khởi động 01/12),
  spark_master + 2 worker `docker start` (không tạo lại). Topic bench_* còn nguyên (10.000.000 / 642.274).
- ✅ Deploy (md5 khớp): `benchmark/load_raw_bench.py`, `benchmark/load_bronze_bench.py` → spark_master ;
  backup bản cũ: scratchpad `container_backup_o1/`.
- ✅ Chạy (≈3–3,5 giờ, cần RAM trống Windows ≥ ~2 GB — 02/12 chỉ còn ~720 MB) :
  `Start-Process -WindowStyle Hidden "D:/apps/Git/bin/bash.exe" -ArgumentList '-lc "cd /e/UNIVERSITY_SUBJECTS/projects/E_Commercial_Data_Pipeline/benchmark && bash scripts/33_run_opt_all.sh > run_opt.log 2>&1"'`
  rồi báo cáo: `bench_run sh -c "cd scripts/py && python make_charts.py --opt 1M 3M 5M 7M 10M --bench-dir ../.. && python render_report.py --opt 1M 3M 5M 7M 10M --opt-index 1M 3M 5M 7M 10M --bench-dir ../.."`
  + viết nhận xét trong `<!-- tối ưu:start/end -->` từng mức + 5.3b README tổng.
- ✅ 02/12 21:40 trả kafka_1 về cấu hình gốc (`KAFKA_HEAP_OPTS=-Xms1G -Xmx1G`), healthy, topic còn nguyên.
- 02/12 15:43 chạy lần 1: R0 190,9 s (r1 165,3 → chậm 15 %), B0 278,0 s (r1 275,4) PARITY OK. R3 lỗi 2 lần:
  - **OOM**: driver ClickHouse JDBC 0.8.3 dựng cả batch INSERT thành 1 chuỗi SQL (`PreparedStatementImpl.executeBatch`
    → StringBuilder) → INSERT 50k dòng làm executor 500m hết heap. Sửa: cờ `--jdbc-batchsize` (raw tối ưu 25000),
    bronze `OPT_BATCHSIZE` 20000 (không dùng 50000) ; thêm biến thể R0b (chạy lại R0 sau các biến thể raw).
  - **INSERT lỗi tạm thời** `in rename: Permission denied` (bind mount ; 29/11: 0 / 29.087 INSERT, 01/12: 3, 02/12: 2)
    → Spark chạy lại task → raw thừa 50.000 dòng lặp (khóa vẫn đúng 994.910). Sửa `32_run_opt.sh`: raw chấp nhận
    dòng thừa nếu số khóa = r1 VÀ có INSERT lỗi trong query_log (`OK_RETRY` → báo cáo `OK*`) ; bronze lệch fingerprint
    vì INSERT lỗi → chạy lại stage 1 lần.
- 3M B12 lần 1 lệch fingerprint vì task chạy lại → bỏ cơ chế "chạy lại stage": bronze so **nội dung theo khóa**
  (`bronze_fingerprint_distinct`, gom theo `(cityHash64(idempotency_key), hash dòng)`) → OK / OK_RETRY / SAI ;
  `spark.task.maxFailures=8` cho o1 (`SPARK_EXTRA_CONF` trong `lib.sh`) ; event log đếm task hỏng + giây bị phí.
- 10M B12 lần 1 báo SAI do lỗi chính hàm kiểm tra (hash dòng có cột NULL = NULL → DISTINCT gộp nhầm), dữ liệu đúng ;
  lần 1 giữ ở `level_10M/opt/bronze_B12_try1/` (2.089 s, task 0 hỏng 3 lần). Chạy lại: 1.585,9 s OK* (1 task hỏng ~498 s).
- Thêm ngoài kế hoạch: `scripts/35_run_opt_baseline10M.sh` = R0 (cấu hình r1) ở 10M cùng ngày: 1.913 s (r1 1.569) →
  so cùng ngày RA ×1,18, RB ×1,93.
- Kết quả chính (×so r1): B12 ×1,77–1,84 (1M–7M), 10M ×1,38 (có task chạy lại) ; RB ×1,34–1,60 ; RA ×0,96–1,18.
  Chi tiết + nhận xét: mục 7 cuối `level_*/README.md`, kết luận ở README tổng 5.3b.
- 02/12 21:55 đã DROP `bench_opt` (theo yêu cầu dọn) ; checkpoint o1 đã xóa hết. Checkpoint cũ `checkpoints/bench` (~17 GB: r1_*, idem*) chờ bạn tự xóa. Chưa áp dụng gì vào loader thật — chỉ làm khi bạn bảo.

## Bước vừa xong
- P0–P2 ✅. Seed: 213.764 snapshot hợp lệ / 26.467 sản phẩm, không đổi 59,9%, "đã bán" ≥ 1000 luôn là `Nk`.
- P3/P4 (2026-11-29): `dataset/validate.py` (bất biến + so seed + 8 biểu đồ → `VALIDATION.md`), `dataset/DATASET.md`
  (thiết kế + giới hạn), `scripts/py/vizstyle.py` (palette skill dataviz).
  - 1% (`data/small`) và 10% (`data/s10*`): **0 lỗi bất biến**; KS giá theo lá trung vị 0,07; ảnh 13,4%; lệch cột 1,0%.
  - Đã sửa sau khi đo ở 10%: seller theo tỉ trọng L1 thật (Tiki Trading 3,5% → 6,8% sản phẩm), kẹp ảnh hưởng quy mô
    seller lên độ phổ biến (Tiki đang chiếm 67% lượng bán), store official chỉ lấy 10% listing của brand
    (official 31% → 18% sản phẩm, seed 20%; doanh thu official ~42%), 4 luồng rng tách riêng + vòng hiệu chỉnh
    trên toàn catalog (`lam`, `m`, `cap_med`), validate so seed ở ngày thường 18/11.
  - Thử γ làm phẳng đầu seller: bỏ (Tiki tụt 3,7%). Top 1% seller ~45% vs seed 33% (thị trường đông seller hơn ~4×) — ghi ở DATASET.md.
- P5/P6 đã viết, CHƯA chạy: `bench.env`, `scripts/{lib.sh,10_generate.sh,20_load_kafka.sh,30_run_level.sh,status.sh}`,
  `scripts/py/{load_kafka.py,run_dashboard_queries.py}`, `jobs/{load_raw_bench.py,load_bronze_bench.py,bench_progress_listener.py}`.

## Bước tiếp theo (kế hoạch 29/11 đã duyệt; chi tiết ở `PLAN.md`, mục "▶ Phiên 29/11")

Đã chốt: heap Kafka 512m (override) ; Spark **2 worker**, checkpoint dùng chung ; Claude được `docker cp` vào `spark_master` (backup + diff).

1. ⚠ BẠN tự xóa (Claude không được xóa): `benchmark/dataset/seed_v1`, `benchmark/data/{small,s10,s10b,s10c}`,
   `benchmark/data/cat_check.py`, `benchmark/level_100k_raw.console` (rác), thư mục rỗng
   `docker_mount/spark_standalone/worker1_checkpoints_backup_20261129`. Sau P8: `benchmark/level_100k/` (bản thử, không vào so sánh).
2. ✅ Hạ tầng: kafka_1 heap 512m ; 2 worker mount `spark_master/checkpoints` → `/opt/spark/checkpoints` ;
   **sửa mạng worker** (xem Ghi chú) ; master + 2 worker ALIVE.
3. ✅ Deploy (md5 khớp): `ETL/a_raw/load_raw_review_snapshot.py`, `ETL/b_bronze/preprocessing_func/product_snapshot_norm.py`,
   `ETL/b_bronze/load_bronze_product_snapshot.py` (container còn bản dropDuplicates cũ), `benchmark/*.py`
   (`bench_progress_listener.py`, `load_raw_bench.py`, `load_bronze_bench.py`). Backup bản cũ: scratchpad `container_backup_20261129/`.
4. ✅ Kafka: `data/kafka_levels.json` (100k, 1M, 3M, 5M, 7M, 10M ; cắt 10M lúc 2026-11-27 21:13).
5. ✅ validate bản đầy đủ (exit 0).
6. ✅ P6 thử 100k (`RUN=t0`): raw 99.484 / 2.852 dòng = số khóa khác nhau ; bronze Spark 74 s vs SQL 2,6 s (sản phẩm) ; PARITY OK ;
   silver + name_alias, gold 11 file, mart 8 file, serve 43×3 truy vấn 0 lỗi.
7. ✅ P7: `RUN=t0 bash scripts/50_report.sh 100k` → `level_100k/README.md` + `charts/`.
8. 🔄 P8:
   - ✅ `bash scripts/00_setup.sh` ;
   - ✅ `bash scripts/40_idempotency_test.sh 1M` → `idempotency/RESULT.md`: raw +99.437 trùng (chạy lại batch 2), +99.484 (đọc lại 100k),
     review +55.652 (đọc 2 lần) ; bronze 994.910 / 55.652 dòng, **0 trùng** ;
   - ✅ máy cắm sạc, sleep khi cắm sạc = Never (kiểm `powercfg`) → **đừng rút sạc / gập máy** tới khi xong ;
   - 🔄 chạy dài, tách khỏi Claude (~6–7 giờ), đã khởi động 08:12 29/11 (PID Windows 19808, log `benchmark/run_all.log`):
     `Start-Process -WindowStyle Hidden "D:/apps/Git/bin/bash.exe" -ArgumentList '-lc "cd /e/UNIVERSITY_SUBJECTS/projects/E_Commercial_Data_Pipeline/benchmark && RUN=r1 bash scripts/31_run_all.sh > run_all.log 2>&1"'`
     → theo dõi `bash scripts/status.sh` ; đứt giữa chừng thì chạy lại đúng lệnh đó (bỏ qua stage có DONE) ;
     - ✅ 1M (08:12–08:25): raw 250 s, bronze Spark 363 s / SQL 47 s (3 lần), silver 16, gold 28, mart 19, serve 22 ; PARITY OK, 0 lỗi truy vấn
     - (không chạy `50_report.sh` trong lúc đo để khỏi tranh CPU — chạy sau khi xong 10M)
     - ✅ 3M (08:25–08:54): raw 620 s, bronze Spark 793 s / SQL 119 s (3 lần), silver 31, gold 59, mart 30, serve 23 ; PARITY OK, 0 lỗi
     - ✅ 5M (08:55–09:37): raw 872 s, bronze Spark 1.203 s / SQL 191 s (3 lần), silver 46, gold 104, mart 67, serve 22 ; PARITY OK, 0 lỗi
     - ✅ 7M (09:37–10:36): raw 1.246 s, bronze Spark 1.668 s / SQL 254 s (3 lần), silver 69, gold 139, mart 85, serve 22 ; PARITY OK, 0 lỗi
     - ✅ 10M (10:37–12:04): raw 1.768, Spark 2.339 / SQL 365, silver 99, gold 191, mart 141, serve 24, dq 233 ; PARITY OK, raw 9.949.905 / 586.732 = số khóa, 0 lỗi ; DQ 276 check: 217 PASS / 13 WARN / 15 FAIL
   - ✅ DQ 10M (`level_10M/dq/`), smoke test dashboard `bench_warehouse` 43/43 + 6/6 trang (sau khi sửa [4.4] Black Friday),
     mẫu sale (×3,7–5,4) / thứ (T7 1,16) trong `mart_kpi_daily` → `level_10M/metrics/kpi_daily.tsv`
   - ✅ `RUN=r1 bash scripts/50_report.sh` (log `report_r1.log`) ; nhận xét viết tay: README tổng mục 5 + khối nhận xét 5 README mức
   - ✅ kafka_1 trả về cấu hình gốc (heap 1G), topic còn nguyên
   - ⬜ CHỜ BẠN: quyết định chạy `99_cleanup.sh` (DB bench_warehouse / bench_idem, checkpoint bench, topic bench_*, data/) ;
     xóa tay: `level_100k/`, `level_10M/metrics/_weekday_tmp.py` + các mục ở bước 1
   - Lưu ý: `31_run_all.sh` báo `syntax error` ở dòng cuối vì Claude sửa comment đầu file lúc script đang chạy (bash đọc
     script theo offset) — chỉ mất dòng log "xong cả", mọi stage + collect_metrics 10M đã chạy xong. Đừng sửa script đang chạy.

## File đã sửa (chưa commit)
P0:
- `.gitignore`
- `src/python/ETL/a_raw/load_raw_review_snapshot.py` (khóa review mới + sửa import)
- `src/python/ETL/b_bronze/preprocessing_func/product_snapshot_norm.py` (`normalize_sold`)
- `src/python/ETL/b_bronze/sql/bronze_udf.sql` (`bronze_normalize_sold`, chuyển xuống sau `bronze_rating_count_text`)
- `src/python/ETL/b_bronze/sql/bench/parity_spark_vs_sql.py` (thêm 11 ca k/tr)
- `src/python/ETL/b_bronze/BRONZE_SQL_PERFORMANCE.md`, `src/python/ETL/d_gold/GOLD_LAYER.md`, `src/python/ETL/d_gold/10_load_gold_fact_review.sql` (ghi chú)
- `src/sql_script/clickhouse/test_data/generate_raw_user_review.sql` (khóa mới)
- `src/sql_script/clickhouse/data_quality/01_raw_dq.sql` (R07/R08 review chỉ băm trường ổn định, R08b thành bảo vệ hồi quy, R10 công thức mới), `02_bronze_dq.sql` (ghi chú B02), `README.md`

P1–P6 (mới, trong `benchmark/`): `PLAN.md`, `PROGRESS.md`, `bench.env`, `docker/`, `dataset/{extract_seed.py,run_extract_seed.sh,
generate.py,validate.py,DATASET.md,VALIDATION.md}`, `dataset/seed/*.json`, `dataset/gen/*.py`, `dataset/figures/`, `scripts/`, `jobs/`.
Xóa được: `dataset/seed_v1/` (seed lần 1), `data/small`, `data/s10`, `data/s10b` (bản thử, gitignore).

## File chờ bạn copy vào `spark_master`
- `benchmark/jobs/*.py` → `/opt/spark/work-dir/spark_job/benchmark/` (P6)
- `src/python/ETL/a_raw/load_raw_review_snapshot.py` → `/opt/spark/work-dir/spark_job/ETL/a_raw/`
- `src/python/ETL/b_bronze/preprocessing_func/product_snapshot_norm.py` → `/opt/spark/work-dir/spark_job/ETL/b_bronze/preprocessing_func/`
- (tùy chọn) `src/python/ETL/b_bronze/sql/` cả thư mục, nếu muốn chạy parity trong container

## Ghi chú / lỗi đang mở
- **29/11 mạng Spark**: worker nằm trên 3 network → executor bind vào IP đầu tiên trong /etc/hosts (kafka-net) còn peer
  phân giải tên worker ra IP spark-net → shuffle FetchFailed "Connection refused". Sửa trong `docker-compose.yml`:
  `--host spark-worker-N.spark-net` + alias chỉ có trên spark-net. Ảnh hưởng cả job thật có shuffle khi chạy 2 worker.
- **29/11 listener**: query chết cũng làm `done` → job báo "xong" exit 0 với raw thiếu. Đã thêm `reached_end` / `error`,
  job `SystemExit` nếu chưa tới offset cuối của mức.
- **29/11 run_stage nuốt lỗi**: `"$@" || rc=$?` tắt `set -e` trong hàm → lỗi mart 07 vẫn ghi DONE. Đã chạy stage trong
  subshell `( set -e; ... ) & wait`.
- **ClickHouse 26.7 từ chối `REPLACE PARTITION ... FROM` stage rỗng** (mart 07 khi mức chưa có ngày sale). Benchmark bật
  `allow_replace_partition_from_empty_source=1` trong `chf`. Loader thật `e_mart/*.sql` CHƯA sửa: mart nào rỗng thì
  loader sẽ lỗi (cần thêm `SETTINGS allow_replace_partition_from_empty_source = 1` vào 8 câu REPLACE nếu bạn muốn).
- Dữ liệu đã nạp bằng khóa review cũ: raw thật cần reset checkpoint `load_raw_review_snapshot_ck` + đọc lại topic;
  test: `run_test_pipeline.sh cleanup generate bronze silver gold mart check`. Tới lúc đó R10 review sẽ FAIL trên dữ liệu cũ.
- R08b: không bỏ như PLAN ghi, mà giữ làm bảo vệ hồi quy (check thay thế "≥2 review khác nội dung chung khóa" chính là R08).
- clickhouse_server bị kill (exit 137) lúc quét seed lần 2 → đã `docker start`. Khi chạy việc nặng trên host, theo dõi RAM.
- **Silver (phát hiện qua DQ 10M, chưa sửa — tầng đang làm dở)**: `load_silver_product.sql` có bước đóng version cũ bị
  comment → 3,9% sản phẩm có 2 version `is_current` (S02a) ; `silver_brand`/`silver_seller` trùng SK khi `rank()` hòa
  `observed_at` (S01/S04d). Gold không bị ảnh hưởng.
- **Dashboard [4.4]** `int('Black Friday')` → đã sửa `src/python/dashboard/views/4_pricing_promotion.py` (sắp theo
  `event_date` qua `sale_events()`), smoke test 0 lỗi trên cả DB thật và bench.
- **Soát 29/11 chiều** (smoke test đầy đủ + 40 biểu đồ):
  - mart `is_reliable_day` loại nhầm 73/88 ngày trên bench (quy tắc so với max cả kỳ). **ĐÃ SỬA 29/11 tối** (bạn duyệt):
    `e_mart/01` so với 0,8 × trung vị 7 ngày liền trước ; nạp lại 8 mart trên `bench_warehouse` (86/88 ngày, loại 01–02/9)
    và DB thật (`run_test_pipeline.sh mart check`, vẫn loại 07/10, 08/10, 12/11) ; smoke test 0 lỗi cả hai DB ;
    xuất lại `level_10M/metrics/kpi_daily.tsv`. Doc: MART_LAYER.md (mục 2, 5.1, 7, 9b, 11), dashboard README, mart_ddl.sql (comment) ;
    vẫn còn: `z_QuyenDoAn/_build/outline_data.py` dòng 789 ghi quy tắc cũ (chưa động vào quyển đồ án) ;
  - đỉnh doanh thu giả do bước nhảy `Nk` của "đã bán" (gold 08) ;
  - sách không có brand -> [2.3]/[2.5]/[5.6] trống khi lọc Nhà Sách (đúng dữ liệu thật, 87 % trong seed) ;
  - đã sửa biểu đồ (make_charts.py, vizstyle.vn): lag chú thích đè đường, nhãn trục x bị cắt, bronze 2 panel,
    serve trùng nhãn / tiêu đề sai "71 truy vấn", resources thiếu nhãn stage + lỗi nhãn trục "DQ", số kiểu Việt ;
  - 1 dòng `ERROR TorrentBroadcast` ở raw 3M lúc query dừng (vô hại, exit 0, raw đủ dòng) ;
  - dung lượng cần dọn: checkpoint bench 17 GB, topic bench_* 4,3 GB, bench_warehouse 4,4 GB + bench_idem 0,35 GB, `data/` ~4 GB.
- refresh_crawler hỏng từ khoảng 09/11 (trang trống 77–100%), có thể do Tiki đổi class CSS — cần kiểm riêng, ngoài phạm vi benchmark.
