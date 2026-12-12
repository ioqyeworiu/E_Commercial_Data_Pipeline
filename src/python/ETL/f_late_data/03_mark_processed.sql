-- 03: gán raw.processed_at cho dòng muộn đã nạp (lightweight UPDATE)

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
