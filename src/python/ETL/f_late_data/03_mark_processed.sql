-- =====================================================================================
-- f_late_data / 03: gán raw.processed_at cho các dòng đến muộn vừa nạp vào bronze.
--
-- Chỉ đánh dấu đúng các dòng raw có key nằm trong bảng tạm late_raw_* (đã phát hiện ở 01, đã nạp ở 02),
-- trong partition run_date. Dòng tới raw sau bước 01 không có trong bảng tạm nên giữ NULL, chờ lần chạy sau.
-- Giá trị gán = processed_at = bronze.ingested_at mà 02 đã ghi -> đối chiếu được raw với bronze theo từng dòng.
-- Dùng lightweight UPDATE: chỉ ghi 1 patch part chứa các dòng được gán, xong ngay khi lệnh trả về.
-- ALTER TABLE ... UPDATE (mutation) phải viết lại mọi part của raw: khoảng 0,3–0,45 s / part trên bind mount
-- Windows (31 s cho raw_product_snapshot 81 part), và chậm dần khi raw có thêm partition.
-- Cần setting enable_block_number_column / enable_block_offset_column trên raw (00_late_setup.sql).
--
-- Tham số: run_date (Date), processed_at (DateTime, giờ Việt Nam)
-- =====================================================================================

UPDATE raw_product_snapshot
    SET processed_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
    WHERE toDate(ingested_at) = {run_date:Date}
      AND processed_at IS NULL
      AND bronze_is_late(observed_at, ingested_at)
      AND idempotency_key IN (SELECT idempotency_key FROM late_raw_product_snapshot);

UPDATE raw_user_review
    SET processed_at = {processed_at:DateTime('Asia/Ho_Chi_Minh')}
    WHERE toDate(ingested_at) = {run_date:Date}
      AND processed_at IS NULL
      AND bronze_is_late(observed_at, ingested_at)
      AND idempotency_key IN (SELECT idempotency_key FROM late_raw_user_review);
