-- Xóa dữ liệu TEST (url_id >= 1.000.000) khỏi raw, rồi dựng lại
DELETE FROM raw_product_snapshot WHERE toInt64OrZero(url_id) >= 1000000;
DELETE FROM raw_user_review WHERE toInt64OrZero(url_id) >= 1000000;
