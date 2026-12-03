# Bộ dữ liệu giả lập Tiki cho benchmark

10.000.000 message snapshot sản phẩm và khoảng 600.000 review. Định dạng giống hệt message của
`src/python/crawler/refresh_crawler.py` và `comment_crawler.py`. Khung thời gian 01/09 → 27/11/2026 (88 ngày, +07:00),
gồm đủ 9.9, 10.10, 11.11 và Black Friday.

- Số đo kiểm chứng (bất biến, so với seed, đặc tính dashboard, biểu đồ) nằm ở **[VALIDATION.md](VALIDATION.md)**. File đó
  do `validate.py` sinh, không sửa tay.
- Mọi tham số lấy từ seed thật `seed/*.json`, do `extract_seed.py` trích từ `z_kafka-data/`.

## 1. Cách chạy

```bash
# trong container công cụ (python 3.11 + numpy/pandas/matplotlib, nối kafka-net + clickhouse-net)
docker compose -f benchmark/docker/bench-compose.yml build
docker compose -f benchmark/docker/bench-compose.yml run --rm bench python dataset/generate.py --scale 1 --workers 4 --out data
docker compose -f benchmark/docker/bench-compose.yml run --rm bench python dataset/validate.py --data data
```

- `--scale 0.01` cho 100k message và 1.500 sản phẩm, chạy khoảng 1 phút. `--scale 0.1` cho 1 triệu message.
- Có thể chạy lại bất cứ lúc nào. Bước đã xong có marker (`tmp/catalog.pkl`, `tmp/calib.json`, `tmp/A_w<k>.done`,
  `manifest.json`) nên được bỏ qua. `--redo-b` trộn lại phase B.
- Dữ liệu **tất định**: mọi số ngẫu nhiên đi qua `rng_for(SEED, khóa…)` (theo `url_id`, seller, review…), nên đổi số worker vẫn ra
  đúng cùng dữ liệu.
- Seed lấy lại bằng `bash benchmark/dataset/run_extract_seed.sh` (khoảng 5 phút, đọc `z_kafka-data/` chỉ đọc qua `kafka-dump-log`).

Kết quả trong `benchmark/data/` (gitignore):

| Đường dẫn | Nội dung |
|---|---|
| `products/part-NNN.csv.gz` | 1 triệu message / file, **sắp toàn cục theo `observed_at`**. Cột = `PRODUCT_FIELDS` + `_kafka_key` + `_dup` |
| `reviews/part-NNN.csv.gz` | 500k message / file, sắp theo `observed_at`. Cột = `REVIEW_FIELDS` + `_kafka_key` + `_dup` |
| `truth/products.csv.gz` | biến ẩn từng sản phẩm: brand / seller chuẩn, độ phổ biến, tốc độ bán, xác suất đánh giá, giảm giá ảo, đang lên, ngày lên / gỡ sàn, tham gia sale, số crawl, đã bán thật cuối kỳ |
| `truth/sellers.csv.gz` | seller: tên, tên chuẩn (cho tài khoản "sinh đôi"), seed thật hay tổng hợp, official, rủi ro, hay giảm giá ảo |
| `truth/brand_variants.csv.gz` | biến thể tên brand → brand chuẩn (đáp án để chấm entity resolution) |
| `manifest.json` | tham số, kết quả hiệu chỉnh, số đếm chính xác, md5 từng part |
| `validation.json` | toàn bộ số đo của `validate.py` |

Quy ước CSV: list (`categoryTree` là chuỗi, còn `additionalInfo`, `images_urls`, `prod_properties`) ghi thành chuỗi JSON, null ghi thành ô
rỗng. `formats.csv_to_product` / `csv_to_review` dựng lại đúng kiểu JSON mà crawler gửi Kafka (`productRate` là float,
`productRateCount` là int, `sellPrice` là chuỗi số…). `_dup = 1` là bản Kafka gửi lặp, giống hệt dòng ngay trước nó.

## 2. Seed: dùng gì từ `z_kafka-data/`

`z_kafka-data/` có 634.648 message sản phẩm, nhưng chỉ **213.764 snapshot hợp lệ (có title)** của 26.467 sản phẩm. Từ 09/11
trở đi crawler ra trang trống 77–100%. Seed không phát lại nguyên dữ liệu, vì nó thuộc phiên bản crawler cũ khác định dạng, có ít
sản phẩm và chỉ kéo dài 18 ngày. `extract_seed.py` chỉ trích **hồ sơ thống kê**:

- **Danh mục:** 100 lá đông nhất (phủ 24 danh mục cấp 1). Mỗi lá có phân vị giá, % giảm, đã bán, đánh giá, brand / seller hay gặp,
  xuất xứ, bảo hành và tối đa 150 tên sản phẩm thật làm mẫu.
- **Thực thể:** 1.822 brand và 1.392 seller thật (kèm thị phần, rating, số đánh giá).
- **Động thái:** khoảng cách crawl, tỉ lệ đổi theo từng trường, phân phối % đổi giá, định dạng hiển thị (`"1k"`, `"(2.7k+ đánh giá)"`…).
- **Review:** phân phối sao (chung và theo L1), % bình luận rỗng theo sao, kho bình luận đã ẩn danh theo (L1, sao), thuộc tính
  biến thể theo L1, tần suất họ / đệm / tên (không lưu tên đầy đủ của người thật), kiểu tên, thâm niên, ảnh, lỗi lệch cột.

## 3. Mô hình sinh

Nguyên tắc: **biến ẩn → quá trình → quan sát qua crawler**. Không bốc ngẫu nhiên từng cột, nên các tương quan tự xuất hiện
(bán nhiều thì nhiều đánh giá, official ít giảm giá ảo…).

### 3.1 Catalog (`gen/catalog.py`)
- **150.000 sản phẩm**, `url_id` từ 3.000.001 đến 3.150.000 (không trùng dữ liệu thật, test 1M+, snapshot 18/11 2M+).
  Số sản phẩm mỗi lá tỉ lệ với `n_seed^0.85`, nên vẫn lệch như sàn thật.
- **Seller:**
  - 1.392 seller thật làm phần đầu; khoảng 4.100 seller tổng hợp làm phần đuôi Pareto(1,6), tên ghép từ token tên shop thật.
  - Tỉ trọng đuôi `tau` được dò để đường Lorenz khớp seed (top 1% khoảng 33%, top 10% khoảng 75% sản phẩm).
  - Seller thật nhận sản phẩm theo **tỉ trọng thật trong từng L1** (Tiki Trading: phần lớn là sách), seller tổng hợp
    chia đều cho 1–3 L1.
  - Thêm `<Brand> Official Store` / `<Brand> Chính Hãng` cho các brand lớn, mỗi store nhận 10% listing của brand đó trong L1.
    Kết quả: official (kể cả Tiki Trading) khoảng 11% seller và 18% sản phẩm (seed: 11,5% và 20,2%).
  - Khoảng 2% là tài khoản "sinh đôi" mang tên biến thể của seller khác. Đáp án nằm trong `truth/sellers`.
- **Thuộc tính seller:** official, rủi ro (3%, rating giảm dần), tốc độ tăng số đánh giá, tần suất đổi giá, xu hướng giảm giá ảo
  (12% seller thường có p = 0,55; còn lại 0,015), tỉ lệ tham gia sale.
- **Tên sản phẩm:** trộn đầu và đuôi giữa 2 tên thật cùng lá, thay brand, đổi mã model / số lượng / "Combo N". Khoảng 2% sản phẩm trùng
  hệt tên với sản phẩm khác (nhiều seller bán cùng hàng).
- **Brand** chỉ dùng tên thật, chọn theo tần suất của lá (gồm `OEM` / `No Brand` / rỗng). 5% listing mang biến thể tên.
- **Mô tả** ngắn (≤ 450 ký tự, 3% rỗng). `additionalInfo` có 5–8 cặp `key_…: value_…` khớp brand / xuất xứ.
- **Giá gốc** theo phân vị giá của lá, làm tròn kiểu Tiki (x9.000 / x99.000, làm tròn nghìn hoặc trăm). Giảm giá nền theo seed.
- **Vòng đời:** 90% đã có từ trước (tuổi lognormal, trung vị khoảng 700 ngày); 8% lên sàn trong kỳ (40% trong 2 tuần trước 11.11);
  2% bị gỡ giữa kỳ. *Khác kế hoạch (83/17/2,5)*: để `is_reliable_day` (≥ 0,9 × số sản phẩm cực đại) không hỏng vì catalog tăng quá nhanh.
- **Biến ẩn của sản phẩm:**
  - độ phổ biến `z` = nhiễu chuẩn + 0,10 × quy mô seller (kẹp ở 3) + 0,25 nếu official − 0,25 × log(giá / trung vị lá);
  - tốc độ bán / ngày, được hiệu chỉnh để đã bán ban đầu khớp tỉ lệ 0 và p90 của seed;
  - xác suất đánh giá (Beta), dò cho khớp tỉ lệ có đánh giá;
  - chất lượng: `p_five` ~ Beta(6; 1,45), `p_bad` ~ Beta(1; 28), riêng 6% brand kém có `p_bad` ×4;
  - 5% "đang lên";
  - giảm giá ảo, độ co giãn theo giá, tham gia từng ngày sale.
- **SCD2:** 3% đổi tên, 1% đổi bảo hành, 0,5% đổi danh mục, mỗi sản phẩm một lần giữa kỳ.

### 3.2 Động thái (`gen/dynamics.py`)
- **Bán:** Poisson không đồng nhất theo giờ:
  `tốc độ × hồ sơ thứ-giờ × hệ số sale × co giãn giá × đường lên sàn / đang lên`.
  - Ngày sale tăng 3–8 lần với sản phẩm tham gia, giảm khoảng 15% trong 3 ngày trước sale.
  - "Đã bán" là tổng lũy kế nên **không bao giờ giảm**.
- **Đánh giá:** mỗi đơn có xác suất sinh 1 đánh giá sau 2–10 ngày. Vì vậy `số đánh giá ≤ đã bán` và cũng không giảm. Sao lấy theo
  chất lượng sản phẩm. `productRate` = trung bình sao, hiển thị 1 chữ số thập phân.
- **Giá:**
  - đổi giá theo tần suất của seller;
  - ngày sale giảm thêm 8–30%, sau sale 15% sản phẩm tăng giá;
  - **giảm giá ảo:** nâng giá gốc 15–40% trong 7 ngày trước sale, giá bán gần như giữ nguyên.
- **Seller:** `sellerRate` và `sellerRateCount` là chuỗi thời gian **của seller**: mọi sản phẩm cùng seller, cùng giờ, thấy cùng giá trị.
- **Crawler (mô hình quan sát):**
  - khoảng cách crawl `clip(12·8^(1−u), 12, 96) × m` giờ (`u` = phân vị độ phổ biến);
  - khoảng cách ×1,3 mỗi lần trang không đổi, đặt lại khi đổi (giống `crawl_state`);
  - **crawler ngừng 10 giờ** ngày 18/10;
  - lỗi selector theo từng trường: seller rỗng 3%, `sellPrice` 0 hoặc `undefined` 0,5%, danh mục rỗng 0,8%, brand 0,3%, mô tả 0,4%,
    `additionalInfo` 0,3%;
  - Kafka gửi lặp 0,5%.
- **Review (comment crawler):**
  - ghé mỗi sản phẩm có đánh giá **sau** snapshot đầu tiên; 10% sản phẩm được ghé lần 2 (≥ 48 giờ sau) và gửi lại review cũ, dùng để kiểm
    khóa idempotency;
  - mỗi lần ghé lấy các review mới nhất, tối đa `cap` (lognormal, trung vị hiệu chỉnh), và luôn ≤ số đánh giá lúc đó;
  - người viết lấy từ khoảng 400k tài khoản (mức hoạt động Zipf 0,75), có ngày tham gia cố định trước ngày review;
  - bình luận lấy từ kho thật theo (L1, sao);
  - ảnh khoảng 13%, `prod_properties` theo L1 với bộ khóa cố định cho từng sản phẩm, 1,3% lệch cột `rate_time`.
  - *Khác kế hoạch:* kế hoạch định lấy toàn bộ `productRateCount` mỗi lần ghé, nhưng seed cho thấy số review trang trả về
    thấp hơn nhiều so với số đánh giá. Vì vậy dùng `cap` hiệu chỉnh để tổng ra khoảng 600k review.

### 3.3 Hiệu chỉnh (`generate.py: calibrate`)
Mỗi sản phẩm có 4 luồng số ngẫu nhiên riêng (giá, bán + đánh giá, crawl, lượt ghé review), nên đổi một tham số chỉ làm
xô lệch luồng của nó và hiệu chỉnh hội tụ êm. Chạy "khô" (không ghi file) trên 8.000 sản phẩm mẫu để ra nghiệm gần đúng:
1. `m` (hệ số khoảng cách crawl): tổng message = 9.950.000 duy nhất.
2. `lam` (tần suất đổi giá và tốc độ đánh giá seller): tìm nhị phân tới khi **50% ± 0,4%** cặp liền nhau giống hệt.
3. `cap_med`: khoảng 600k review khác nhau.
4. Chạy khô **toàn bộ** catalog, tinh chỉnh cả ba tới khi: không đổi trong 50% ± 0,3%, review trong ±3%, đủ message
   duy nhất để cắt đúng 10M. Phase A tất định nên ra đúng các con số này (vd ở 10%: không đổi 49,78%, review 58.731).

Phase B cắt đúng **10.000.000 × scale** message, gồm cả khoảng 0,5% bản gửi lặp. Số thực tế ghi trong `manifest.json`.

## 4. Đặc tính cài sẵn cho dashboard

| Dashboard | Đặc tính |
|---|---|
| 1.2 / 1.5 / 1.6 | Đỉnh ngày sale và dồn số vào lần crawl sau sale, hồ sơ thứ-giờ, ngày 18/10 crawler ngừng 10 giờ |
| 2.3 / 2.4 / 2.5 / 2.7 / 2.8 | Mức tập trung brand khác nhau theo lá, 5% sản phẩm đang lên, Pareto seller / sản phẩm |
| 3.1 – 3.6 | Official khoảng 15% seller nhưng nhiều doanh thu hơn, seller rủi ro rating giảm dần |
| 4.1 – 4.8 | Đổi giá, giảm giá ảo / danh nghĩa / thật, tăng giá sau sale |
| 5.1 – 5.7 | Phân phối sao, review trải nhiều năm, thâm niên reviewer, brand kém nhiều 1–2★, rating ↔ bán |
| 6.1 – 6.8 | Sản phẩm tăng trưởng, lịch sử SCD2 (tên / bảo hành / danh mục) |

## 5. Giới hạn đã biết (đọc kèm VALIDATION.md)

- **Thị phần seller phụ thuộc quy mô thị trường.** Giả lập có khoảng 5.700 seller đang bán (seed 1.392). Ở 10% (khoảng
  3.000 seller), đường Lorenz trùng seed (top 1% giữ 34,5%, seed 32,7%). Ở bản đầy đủ, top 1% (khoảng 57 seller) ôm trọn
  các seller thật lớn nhất nên cao hơn seed. Đã thử làm phẳng phần đầu (`size^γ`), nhưng Tiki Trading tụt từ 7% xuống
  4% sản phẩm nên bỏ.

- **Tỉ lệ đổi theo trường khác seed.** Seed có title / warranty / brand / danh mục đổi khoảng 8–9% số cặp. Phần lớn là do 2 phiên bản
  crawler ghi khác định dạng và trang tải dở. Giả lập giữ nhiễu crawler ở mức thấp để tầng silver không sinh SCD2 giả. Tổng tỉ lệ
  không đổi vẫn hiệu chỉnh về 50% (seed 59,9%), chủ yếu nhờ đổi giá và chuỗi đánh giá của seller.
- **"Đã bán" ≥ 1000 hiển thị `Nk`**, đúng như Tiki. Lượng bán suy từ chênh lệch giữa hai snapshot bị nhảy bậc 1.000. Ở quy mô nhỏ,
  một sản phẩm bán chạy tạo gai đều đặn trên đường doanh thu theo ngày. Ở 10 triệu message các bậc này trung bình bớt, nhưng vẫn là
  đặc tính thật mà gold F2 phải chịu.
- **9.9 gần như không có "giảm giá ảo" theo quy tắc mart 07.** Baseline của 9.9 chỉ có 8 ngày (01–08/09), trong đó 7 ngày giá gốc
  đã bị nâng, nên trung vị giá gốc cũng bị nâng. Đây là giới hạn thật của quy tắc 30 ngày khi lịch sử ngắn, không phải lỗi bộ sinh.
- Trang trống toàn bộ (66% message của seed, do crawler hỏng từ khoảng 09/11) **không** được sinh. Mỗi message đều là snapshot hợp lệ,
  để benchmark đo pipeline chứ không đo lỗi crawler.
