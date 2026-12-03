# Kiểm chứng bộ dữ liệu benchmark

> Sinh tự động bởi `dataset/validate.py` từ `benchmark/data` (scale 1.0, seed 20261128). Không sửa tay.

## 1. Bất biến cứng

| Bất biến | Lỗi |
|---|---|
| `not_sorted` | 0 |
| `dup_not_identical` | 0 |
| `dup_url_observed_at` | 0 |
| `sold_decreased` | 0 |
| `rate_cnt_decreased` | 0 |
| `rate_cnt_gt_sold` | 0 |
| `review_orphan_product` | 0 |
| `review_before_first_snapshot` | 0 |
| `reviews_per_visit_gt_rate_cnt` | 0 |
| `review_older_than_account` | 0 |
| `count_mismatch_manifest` | 0 |

Tổng: **10.000.000** message sản phẩm (9.949.905 duy nhất + 50.095 bản gửi lặp). **150.000** sản phẩm. **100** danh mục lá đang dùng (100 lá gốc + lá mới của SCD2 nếu có). Review: 642.274 message. 586.732 review khác nhau. 3.169 bản gửi lặp. 44.297 lần ghé.

## 2. So với seed Tiki thật

Trạng thái giả lập lấy ở snapshot cuối cùng **trước hết ngày 18/11** (ngày thường. 149.289 sản phẩm) — snapshot cuối của khung thời gian rơi vào Black Friday nên giá và % giảm sẽ lệch.

| Đặc tính | Seed | Giả lập |
|---|---|---|
| Cặp snapshot liền nhau giống hệt | 59.9% | **50.1%** (mục tiêu 50%) |
| Giá bán p10 / p50 / p90 / p99 (₫) | 55.000 / 189.250 / 868.000 / 6.700.000 | 47.600 / 185.000 / 719.000 / 8.490.000 |
| KS giá theo lá (trung vị / p90; 0 = trùng seed) | — | 0.033 / 0.089 |
| Sản phẩm đang giảm giá | 30.3% | 34.7% |
| Đã bán = 0 | 49.0% | 48.8% |
| Đã bán p75 / p90 / p99 | 7 / 51 / 2.000 | 5 / 37 / 1.000 |
| Có đánh giá | 30.1% | 27.0% |
| Số đánh giá p50 / p90 / p99 | 3 / 42 / 584 | 3 / 43 / 854 |
| Brand `OEM` / `No Brand` / trống | 46.1% | 50.9% |
| Seller: top 1% / top 10% nắm % sản phẩm | 32.7% / 75.2% | 44.6% / 74.7% |
| Sao 5★ / 1★ | 80.7% / 1.7% | 77.4% / 2.2% |
| Review có ảnh | 13.0% | 13.3% |
| Review lệch cột rate_time | 1.3% | 1.0% |

## 3. Đặc tính dashboard cần

- Official: 11.3% số seller đang bán, **45.6%** doanh thu ước tính.
- Lượng bán quan sát được (Δ đã bán, gán vào ngày crawl thấy nó) so với trung vị 14 ngày trước: 9.9 ×4.6 (hôm sau ×2.6), 10.10 ×4.1 (hôm sau ×2.6), 11.11 ×4.5 (hôm sau ×2.3), Black Friday ×3.8.
- Chỉ số lượng bán theo thứ (T2…CN, trung bình = 1, chỉ sản phẩm đã bán < 1000, bỏ 3 ngày trước sale, ngày sale, ngày sau sale và ngày crawler ngừng, khử xu hướng bằng trung bình 7 ngày; bộ sinh dùng 0.96 / 0.95 / 0.97 / 0.98 / 1.01 / 1.06 / 1.07): 0.99 / 0.95 / 0.95 / 0.98 / 1.00 / 1.04 / 1.08.
- HHI brand theo lá (trung vị / p90): 1765 / 4148.
- Verdict khuyến mãi (quy tắc mart 07): 9.9: giảm giá ảo 12, giảm thật 49614, giảm danh nghĩa 13302, không giảm 25838, không đủ dữ liệu 105; 10.10: giảm giá ảo 4931, giảm thật 52265, giảm danh nghĩa 8052, không giảm 26702, không đủ dữ liệu 86; 11.11: giảm giá ảo 4905, giảm thật 56371, giảm danh nghĩa 8489, không giảm 28977, không đủ dữ liệu 324; Black Friday: giảm giá ảo 3624, giảm thật 52506, giảm danh nghĩa 8647, không giảm 26417, không đủ dữ liệu 1.

## 4. Biểu đồ

![Phân vị giá bán](figures/price_quantiles.png)

![Tỉ trọng danh mục cấp 1](figures/l1_share.png)

![Đường Lorenz seller](figures/seller_lorenz.png)

![Tỉ lệ thay đổi theo trường](figures/field_change.png)

![Phân phối sao](figures/stars.png)

![Snapshot theo ngày](figures/daily_messages.png)

![Doanh thu ước tính theo ngày](figures/daily_revenue.png)

![Verdict khuyến mãi](figures/promo_verdicts.png)
