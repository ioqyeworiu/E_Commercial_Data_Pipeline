# Kiểm thử idempotency: Spark đọc lại Kafka (mức 1M)

> Sinh tự động bởi `scripts/40_idempotency_test.sh` + `scripts/py/idem_report.py`. DB riêng `bench_idem`.

Mức 1M: 1.000.000 message sản phẩm (gồm bản Kafka gửi lặp), 55.963 message review.

Checkpoint sau A1: `offsets=2 commits=1` ; sau A2: `offsets=11 commits=10` (A1 có offsets của batch 2 nhưng chưa có commits -> Spark phải chạy lại batch đó).

| Bước | Bảng | Số dòng | Khóa khác nhau | Bản trùng |
|---|---|---:|---:|---:|
| A1: job raw sản phẩm chết ngay sau khi ghi batch 2, trước khi Spark commit | `raw_product_snapshot` | 298.420 | 298.420 | **0** |
| A1: job raw sản phẩm chết ngay sau khi ghi batch 2, trước khi Spark commit | `raw_user_review` | 0 | 0 | **0** |
| A2: chạy lại cùng checkpoint (Spark xử lý lại batch 2) | `raw_product_snapshot` | 1.094.347 | 994.910 | **99.437** |
| A2: chạy lại cùng checkpoint (Spark xử lý lại batch 2) | `raw_user_review` | 0 | 0 | **0** |
| B: checkpoint mới, đọc lại 100k message đầu của topic sản phẩm | `raw_product_snapshot` | 1.193.831 | 994.910 | **198.921** |
| B: checkpoint mới, đọc lại 100k message đầu của topic sản phẩm | `raw_user_review` | 0 | 0 | **0** |
| C: review đọc 2 lần bằng 2 checkpoint khác nhau | `raw_product_snapshot` | 1.193.831 | 994.910 | **198.921** |
| C: review đọc 2 lần bằng 2 checkpoint khác nhau | `raw_user_review` | 111.304 | 55.652 | **55.652** |
| Sau loader bronze (SQL) | `bronze_product_snapshot` | 994.910 | 994.910 | **0** |
| Sau loader bronze (SQL) | `bronze_user_review` | 55.652 | 55.652 | **0** |
| Sau loader bronze (SQL) | `raw_product_snapshot` | 1.193.831 | 994.910 | **198.921** |
| Sau loader bronze (SQL) | `raw_user_review` | 111.304 | 55.652 | **55.652** |

## Kết luận

- Raw là **at-least-once**: chạy lại batch 2 sau crash thêm 99.437 bản trùng sản phẩm ; đọc lại 100k message bằng checkpoint mới thêm 99.484 ; đọc review 2 lần thêm 55.652. Dedup bằng state của Spark chỉ có tác dụng trong 1 checkpoint.
- Bronze **đạt**: 0 bản trùng theo `idempotency_key`; số dòng bronze bằng số khóa khác nhau của raw.
- Khóa review = sha2(url_id ‖ user_name ‖ comment ‖ star_score ‖ prod_properties): cùng review crawl / đọc lại ra cùng khóa nên chỉ còn 1 dòng ở bronze.
