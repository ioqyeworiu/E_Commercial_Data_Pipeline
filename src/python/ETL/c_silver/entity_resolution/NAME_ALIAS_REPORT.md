# Entity resolution cho brand và seller bằng MinHash LSH: báo cáo độ chính xác

- **Ngày chạy:** 2026-11-16, ClickHouse 26.7. Dữ liệu là bộ test synthetic gồm 10 triệu snapshot, `url_id ≥ 1000000`.
- **File liên quan** (cùng thư mục):
  - [`load_silver_name_alias.sql`](load_silver_name_alias.sql): tạo alias.
  - [`eval_silver_name_alias.sql`](eval_silver_name_alias.sql): đánh giá. Mọi con số trong báo cáo này lấy từ output của file này. Các mã M0 đến M8 dẫn tới từng phần của file.

---

## 1. Mục tiêu

TEACHER_NOTE 1.3 nêu vấn đề: nguồn chỉ có **tên** brand và seller, nên cùng một thực thể có thể xuất hiện dưới nhiều tên (`Samsung`, `SAMSUNG`, `Samsung Official`, `Samsnug`, `Samsung Store`…). Nếu cấp ID theo tên thì một thực thể bị tách thành nhiều ID.

Cách làm ở tầng `c_silver`:

- Mỗi tên brand hoặc seller có thêm cột **`name_alias`**, là tên **gần nhất** với nó, tìm bằng MinHash LSH. Không có tên nào đủ gần thì `name_alias` là chính tên đó.
- **Không xóa và không sửa bản ghi nào.** Logic cũ giữ nguyên: `load_silver_brand.sql`, `load_silver_seller.sql`, gold, mart và Spark. Bước mới chỉ ghi vào cột `name_alias`. Checksum của mọi cột khác trước và sau khi chạy giống hệt:

  | Bảng | Số dòng | Checksum các cột cũ (trước = sau) |
  |---|--:|---|
  | `silver_brand` | 5.850 | `2571030972107496021` |
  | `silver_seller` | 205.706 | `15088716524386394747` |

  *Cập nhật 2026-12-01:* `load_silver_brand.sql` và `load_silver_seller.sql` đổi `rank()` sang `row_number()` để hết trùng SK (DQ S01/S04d). Vì vậy silver còn 5.849 / 205.655 dòng. Bảng trên vẫn là số đo lúc làm entity resolution. Kết quả alias không đổi: 3.723 tên brand, 1.442 alias cùng key, 0 alias mờ; 7.733 tên seller, 0 alias.

## 2. Tóm tắt kết quả

| | Brand | Seller |
|---|---|---|
| Ngưỡng τ đang dùng | **0,6** | **0,9** |
| Gộp sai trên dữ liệu pipeline (hard negative) | **0 / 3.721** | **0 / 7.732** |
| Alias tạo ra trên pipeline | 1.442 tên (100% cùng key, ví dụ `KALIO → Kalio`); 0 alias mờ | 0 (dữ liệu synthetic không có biến thể seller) |
| Benchmark tên thật, tại τ đang dùng | precision **1,000**, recall **0,497** | precision **1,000**, recall **0,314** |
| Baseline chỉ gộp cùng key (τ = 1,0) | recall 0,363 | recall 0,294 |
| Benchmark tên thật, tại τ = 0,6 | (như trên) | precision **1,000**, recall **0,922**, F1 0,960 |

Đọc bảng này như sau:

1. **Brand:** MinHash tăng recall trên tên thật từ 0,363 lên 0,497 (thêm 13,4 điểm), và không có alias sai nào.
2. **Seller:** trên tên thật, τ = 0,6 bắt được 92% biến thể mà không gộp sai lần nào. Tuy vậy, seller synthetic được sinh dày đặc: hai seller **khác nhau** như `thời trang raran` và `thời trang rarara` có Jaccard tới 0,857. Đặt τ = 0,6 trên dữ liệu hiện tại sẽ gộp sai 99,4% seller (M2), nên τ phải là 0,9. Khi có dữ liệu crawl thật thì cần chỉnh lại τ của seller (mục 7).
3. **MinHash và LSH chạy đúng như lý thuyết:**
   - Sai số ước lượng Jaccard có MAE là 0,034, so với độ lệch chuẩn lý thuyết 0,039–0,044.
   - Đường S-curve thực nghiệm bám đường lý thuyết.
   - Với mọi tên mẫu có tên gần nhất đạt J ≥ τ, LSH tìm đúng tên gần nhất (100%).
   - Số cặp phải so sánh giảm còn 0,5% (brand) và 12,8% (seller) so với brute-force.
4. **Giới hạn chính:** Jaccard trên 3-gram ký tự bắt kém lỗi gõ ở **tên ngắn**. Ví dụ `Asus` và `Asns` chỉ có J = 0,14, còn `Xiaomi` và `Xiamoi` có J = 0,2. Mục 8 và 9 phân tích kỹ.

## 3. Thuật toán

```
silver_brand.name / silver_seller.name (tên distinct)
   │ 1. match_key   brand: brand_normalized (Spark normalize_brand)
   │                seller: er_match_key = chữ thường, bỏ dấu, bỏ ký tự không phải chữ/số
   │ 2. shingle     tập 3-gram ký tự của '#' + key + '#'
   │ 3. MinHash     K = 128: minhash_i = min_g cityHash64(i, g)
   │ 4. LSH         32 band x 4 hàng, hai tên trùng >= 1 band -> cặp ứng viên
   │ 5. xác minh    Jaccard CHÍNH XÁC trên tập shingle của cặp ứng viên
   │ 6. alias       nn_name = tên khác có Jaccard cao nhất
   ▼                name_alias = nn_name nếu J >= τ, ngược lại = name
silver_name_alias (audit) ──joinGet──► ALTER TABLE silver_brand / silver_seller UPDATE name_alias
```

| Tham số | Giá trị | Ghi chú |
|---|---|---|
| Shingle | 3-gram ký tự (đếm theo code point UTF-8), thêm `#` ở hai đầu | Tên ngắn vẫn có đủ shingle. Đầu và cuối tên được đánh dấu riêng. |
| K (số hàm băm) | 128 | Độ lệch chuẩn của J ước lượng là √(J(1−J)/128), tối đa 0,044 |
| LSH | b = 32 band, r = 4 hàng | Ngưỡng S-curve ≈ (1/b)^(1/r) ≈ 0,42 |
| τ | brand 0,6 · seller 0,9 | Định nghĩa một chỗ trong UDF `er_tau()` |
| Hòa | J cao hơn, rồi nhiều sản phẩm hơn, rồi tên nhỏ hơn theo thứ tự chữ cái | Tất định, chạy lại cho cùng kết quả |
| Không so khớp | key rỗng và brand vô danh (`oem`, `nobrand`, `khongthuonghieu`, …) | Alias của các tên này là chính nó, vì `OEM` không phải một thương hiệu |

Xác suất để một cặp có Jaccard J trở thành ứng viên là P(J) = 1 − (1 − J⁴)³²:

| J | 0,3 | 0,4 | 0,5 | 0,6 | 0,7 | 0,8 |
|---|--:|--:|--:|--:|--:|--:|
| P(ứng viên) | 0,229 | 0,564 | 0,873 | 0,988 | 0,9998 | ≈1 |

Vì τ ≥ 0,6, gần như mọi cặp đạt ngưỡng đều được LSH đưa ra làm ứng viên (≥ 98,8%). Các cặp có J thấp phần lớn bị loại ngay từ bước LSH. Nhờ vậy không phải so sánh mọi cặp.

Ví dụ về điểm yếu của Jaccard trên tên ngắn: `samsung` và `samsnug` có 3-gram `{#sa, sam, ams, msu, sun, ung, ng#}` và `{#sa, sam, ams, msn, snu, nug, ug#}`. Hai tập chung 3 phần tử trên tổng 11, nên J = 0,27. Một lỗi gõ làm hỏng tới 3–4 shingle của một tên 7 chữ.

**Vì sao alias là "tên gần nhất" chứ không phải "tên đại diện của nhóm":** đây là yêu cầu của đồ án. Quan hệ này không bắc cầu, nên A → B và B → A có thể xảy ra. Muốn gộp thành cụm thì có thể tính thành phần liên thông từ bảng `silver_name_alias` (mục 9).

## 4. Output

| Đối tượng | Loại | Nội dung |
|---|---|---|
| `silver_brand.name_alias`, `silver_seller.name_alias` | cột String (cột của `silver_seller` mới thêm) | Tên gần nhất, hoặc chính tên đó. Chỉ cột này được ghi, bằng `ALTER … UPDATE` với `joinGet`. |
| `silver_name_alias` | MergeTree, `PARTITION BY dataset` | Bảng audit, mỗi tên một dòng. Gồm `nn_name`, `nn_jaccard` (chính xác), `nn_jaccard_est` (MinHash), `n_candidates`, `tau`, `alias_method` (`exact_key` / `minhash` / `self` / `skip`), `name_alias`. |
| `silver_er_input` | MergeTree, `PARTITION BY dataset` | Đầu vào của từng dataset: `'pipeline'` (dữ liệu silver) và `'benchmark'` (do file eval sinh), kèm nhãn đúng cho benchmark |
| `silver_name_alias_join` | Join engine | Bảng tra cứu cho `joinGet` |
| `silver_er_nearest(ds = …)` | view có tham số | Toàn bộ logic MinHash LSH. File load và file eval cùng gọi view này, nên eval đo đúng logic chạy thật. |
| `er_tau`, `er_match_key`, `er_shingles`, `er_minhash`, `er_lsh_bands`, `er_jaccard`, `er_minhash_sim`, `er_skip_match`, `er_alias_method`, … | SQL UDF | Hàm dùng chung |

Kết quả của lần chạy này trên dataset `'pipeline'`:

| entity_type | Số tên | `exact_key` | `minhash` | `self` | `skip` | Cặp ứng viên LSH |
|---|--:|--:|--:|--:|--:|--:|
| brand | 3.723 | 1.442 | 0 | 2.279 | 2 | 36.607 |
| seller | 7.733 | 0 | 0 | 7.732 | 1 | 3.832.088 |

Ở mức dòng, có 1.443 trên 5.850 dòng `silver_brand` có `name_alias ≠ name` (ví dụ `KALIO → Kalio`, `Elkuix Chính Hãng → Elkuix`). Không dòng nào có tên mà `name_alias` lại rỗng.

## 5. Phương pháp đánh giá

### 5.1. Ground truth (M0, M1)

ClickHouse chưa có dữ liệu crawl thật, chỉ có bộ synthetic sinh bởi `test_data/generate_raw_product_snapshot.sql`. Bộ sinh ghép âm tiết thành 3.000 tên brand và các tên seller. Các biến thể brand mà nó tạo ra (HOA, thường, `' Official'`, `' Chính Hãng'`) đã được `brand_normalized` gộp lại. Hai kiểm tra xác nhận điều này:

| Kiểm tra | Kết quả |
|---|---|
| **M0** parity: bản SQL `er_match_key('brand', ·)` so với `brand_normalized` của Spark, trên toàn bộ 7.229 chuỗi brand ở bronze | 7.229 / 7.229 khớp (100%) |
| **M1** brand: tính lại chỉ số brand `bi` của bộ sinh từ `url_id`, rồi so với `brand_normalized` | 3.000 key, 3.000 thực thể, 3.000 cặp: song ánh |
| **M1** seller: tên so với `match_key` | 7.732 tên, 7.732 key: đơn ánh |

Từ đó suy ra: **mỗi key là một thực thể riêng.** Trên dữ liệu pipeline, mọi alias trỏ sang một key khác đều là **gộp sai**. Nhãn đúng của một tên là `entity_type:match_key`.

### 5.2. Benchmark có nhãn (dataset `'benchmark'`)

Chỉ dữ liệu synthetic thì chưa đủ. Nó không có biến thể mờ nào nên không đo được recall, và tên của nó dày đặc bất thường. Vì vậy benchmark gồm ba phần:

1. **Toàn bộ tên pipeline**, đóng vai nhiễu: 3.723 brand và 7.733 seller.
2. **Tên thật kiểu Tiki:** 50 brand (Thiên Long, Biti's, Điện Quang, Lock&Lock, Samsung, Xiaomi, …) và 29 seller (nhà sách phương nam, samsung official store, bách hóa xanh, …).
3. **Biến thể có nhãn,** sinh tất định bằng `cityHash64` từ 300 brand, 300 seller synthetic và toàn bộ tên thật. Mỗi nguồn sinh một biến thể cho mỗi loại:

| Loại | Ví dụ | Ghi chú |
|---|---|---|
| `typo_delete` | Trung Nguyên → Trug Nguyên | xóa 1 chữ (không đụng chữ đầu) |
| `typo_substitute` | La Roche-Posay → La toche-Posay | thay 1 chữ |
| `typo_transpose` | Xiaomi → Xiamoi | đổi chỗ 2 chữ liền nhau |
| `typo_insert` | Unilever → Unillever | lặp 1 chữ |
| `spacing_punct` | thêm ` `, `-` hoặc `.` vào giữa tên | key bỏ ký tự này nên hai bên cùng key |
| `no_diacritics` | Điện Quang → Dien Quang | key bỏ dấu nên hai bên cùng key |
| `suffix_noise` | + ` Store`, ` VN`, ` Official`, ` Chính Hãng`, ` Shop`, ` Việt Nam` (seller: ` vn`, ` store`, ` hcm`, …) | `Official` / `Chính Hãng` đã bị `normalize_brand` bỏ |
| `prefix_noise` (chỉ seller) | shop / cửa hàng / nhà sách / tiệm + tên | |

Có bốn trường hợp biến thể bị loại vì không có nhãn đúng:
- trùng một tên đã có;
- có key trùng key của một thực thể **khác**;
- hai biến thể từ hai thực thể khác nhau ra cùng một key (ví dụ `Lkuia` và `Lkuia Official`);
- biến thể không đổi gì (ví dụ bỏ dấu một tên vốn không có dấu).

Quy mô benchmark (M8c):

| entity_type | subset | Bản gốc | Biến thể |
|---|---|--:|--:|
| brand | real | 50 | 308 |
| brand | synthetic | 3.723 | 1.740 |
| seller | real | 29 | 216 |
| seller | synthetic | 7.733 | 2.227 |

Benchmark chạy **đúng** logic của file chính: cùng view `silver_er_nearest`, cùng `er_tau` và cùng `er_alias_method`.

### 5.3. Chỉ số

Các chỉ số tính trên các tên không bị skip, tại ngưỡng τ:

- `aliased`: tên có `name_alias ≠ name`, tức có `nn_name` và J ≥ τ.
- `correct`: tên đã aliased và nhãn của `nn_name` trùng nhãn của tên.
- `has_dup`: trong tập còn ít nhất một tên khác cùng nhãn, tức tên này đáng lẽ phải có alias.
- **precision** = correct / aliased. Đây là tỉ lệ alias đúng thực thể.
- **recall** = correct / has_dup. Đây là tỉ lệ tên có bản trùng được gán alias đúng.
- **F1** = trung bình điều hòa của precision và recall.
- **accuracy** = tỉ lệ tên có cột `name_alias` "đúng": tên đã aliased thì phải correct, tên không aliased thì phải không có bản trùng.

## 6. Kết quả

### 6.1. Dữ liệu pipeline: hard negative (M2)

Số alias trỏ sang key khác, tức gộp sai, theo từng ngưỡng:

| τ | 0,3 | 0,4 | 0,5 | **0,6** | 0,7 | 0,8 | **0,9** | 1,0 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| brand (3.721 tên) | 2.277 | 2.248 | 1.489 | **0** | 0 | 0 | 0 | 0 |
| seller (7.732 tên) | 7.731 | 7.731 | 7.731 | 7.689 | 5.192 | 2.720 | **0** | 0 |

Phân bố Jaccard của tên gần nhất (M2b):

| entity_type | <0,4 | [0,4; 0,5) | [0,5; 0,6) | [0,6; 0,7) | [0,7; 0,8) | [0,8; 0,9) | [0,9; 1) | = 1 | J lớn nhất giữa hai key khác nhau |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| brand | 31 | 759 | 1.489 | 0 | 0 | 0 | 0 | 1.442 | **0,571** |
| seller | 1 | 0 | 42 | 2.497 | 2.472 | 2.720 | 0 | 0 | **0,857** |

Các cặp khác thực thể giống nhau nhất (M2c):

| entity_type | Tên | Tên gần nhất | J | J ước lượng (MinHash) |
|---|---|---|--:|--:|
| brand | Andeon | Andeo | 0,571 | 0,570 |
| brand | Anliix | Anlix | 0,571 | 0,609 |
| seller | thời trang raran | thời trang rarara | 0,857 | 0,844 |
| seller | anlia official store | anliia official store | 0,850 | 0,875 |

Bộ sinh ghép 30 × 10 × 10 âm tiết, nên rất nhiều thực thể **chỉ khác nhau một chữ**. Với seller, phần chung dài (`thời trang `, ` official store`) chiếm phần lớn tập shingle, nên J lên tới 0,86. Ở mức ký tự, trường hợp này **không phân biệt được** với một lỗi gõ của cùng seller. Vì vậy số gộp sai ở đây là **cận trên bi quan**: tên thật hiếm khi dày đặc như vậy.

### 6.2. Benchmark: precision, recall, F1 theo ngưỡng (M3)

**Tên thật** (subset `real`):

| entity_type | τ | aliased | correct | gộp sai | precision | recall | F1 |
|---|--:|--:|--:|--:|--:|--:|--:|
| brand | 0,3 | 286 | 273 | 13 | 0,955 | 0,763 | **0,848** |
| brand | 0,4 | 266 | 258 | 8 | 0,970 | 0,721 | 0,827 |
| brand | 0,5 | 233 | 231 | 2 | 0,991 | 0,645 | 0,782 |
| brand | **0,6** | 178 | 178 | 0 | **1,000** | **0,497** | 0,664 |
| brand | 0,7 | 150 | 150 | 0 | 1,000 | 0,419 | 0,591 |
| brand | 0,9 | 131 | 131 | 0 | 1,000 | 0,366 | 0,536 |
| brand | 1,0 (chỉ cùng key) | 130 | 130 | 0 | 1,000 | 0,363 | 0,533 |
| seller | 0,3 | 242 | 241 | 1 | 0,996 | 0,984 | **0,990** |
| seller | 0,5 | 237 | 237 | 0 | 1,000 | 0,967 | 0,983 |
| seller | 0,6 | 226 | 226 | 0 | 1,000 | 0,922 | 0,960 |
| seller | 0,7 | 174 | 174 | 0 | 1,000 | 0,710 | 0,831 |
| seller | 0,8 | 111 | 111 | 0 | 1,000 | 0,453 | 0,624 |
| seller | **0,9** | 77 | 77 | 0 | **1,000** | **0,314** | 0,478 |
| seller | 1,0 (chỉ cùng key) | 72 | 72 | 0 | 1,000 | 0,294 | 0,454 |

**Tên synthetic** (subset `synthetic`, gồm cả 11 nghìn tên pipeline):

| entity_type | τ | aliased | correct | gộp sai | precision | recall | F1 | accuracy |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| brand | 0,5 | 4.194 | 2.516 | 1.678 | 0,600 | 0,739 | 0,662 | 0,577 |
| brand | **0,6** | 2.328 | 2.293 | 35 | **0,985** | **0,673** | **0,800** | 0,796 |
| brand | 0,7 | 2.131 | 2.130 | 1 | 0,9995 | 0,626 | 0,770 | 0,767 |
| brand | 1,0 | 2.068 | 2.068 | 0 | 1,000 | 0,607 | 0,756 | 0,755 |
| seller | 0,6 | 9.504 | 1.855 | 7.649 | 0,195 | 0,734 | 0,308 | 0,191 |
| seller | 0,8 | 3.623 | 990 | 2.633 | 0,273 | 0,392 | 0,322 | 0,583 |
| seller | **0,9** | 801 | 801 | 0 | **1,000** | **0,317** | **0,481** | **0,827** |
| seller | 1,0 | 764 | 764 | 0 | 1,000 | 0,302 | 0,464 | 0,823 |

Tại ngưỡng đang dùng, cả bốn nhóm đều có precision từ 0,985 đến 1,000. Với 0 lỗi trên 178 alias brand thật, "quy tắc ba" cho cận trên 95% của tỉ lệ gộp sai là khoảng 3/178 ≈ 1,7%.

### 6.3. Recall theo loại biến thể (M4)

Bảng dưới là tỉ lệ biến thể được gán alias về đúng nguồn. `J nguồn` là Jaccard trung bình giữa biến thể và tên gốc của nó.

| Loại biến thể | J nguồn (brand thật) | Brand thật, τ 0,6 | Brand synth., τ 0,6 | Seller thật, τ 0,6 | Seller thật, τ 0,9 | Seller synth., τ 0,9 |
|---|--:|--:|--:|--:|--:|--:|
| `spacing_punct` | 1,000 | **1,00** | **1,00** | **1,00** | **1,00** | **1,00** |
| `no_diacritics` | 1,000 | **1,00** | **1,00** | **1,00** | **1,00** | **1,00** |
| `typo_insert` | 0,662 | 0,76 | 0,58 | 1,00 | 0,07 | 0,05 |
| `suffix_noise` | 0,686 | 0,44 | 0,38 | 0,86 | 0,07 | 0,07 |
| `prefix_noise` | – | – | – | 0,83 | 0,03 | 0,00 |
| `typo_delete` | 0,431 | 0,12 | 0,07 | 0,97 | 0,00 | 0,00 |
| `typo_substitute` | 0,374 | 0,02 | 0,05 | 0,90 | 0,00 | 0,02 |
| `typo_transpose` | 0,292 | 0,04 | 0,02 | 0,79 | 0,00 | 0,00 |

Các điểm rút ra:

- **Bỏ dấu và khác khoảng trắng / ký tự đặc biệt:** khóa chuẩn hóa đã xử lý trọn vẹn (recall 100%).
- **Lỗi gõ ở brand:** brand thường ngắn (5–8 chữ), nên một lỗi gõ làm J tụt xuống 0,29–0,43. Ở τ = 0,6, `typo_insert` vẫn bắt được 76%, nhưng `typo_substitute` và `typo_transpose` gần như bị bỏ sót. Muốn bắt chúng thì phải hạ τ xuống 0,3–0,5, mà trên dữ liệu synthetic như vậy sẽ gộp sai 1.489 brand (M2).
- **Seller thật:** tên seller dài hơn nên lỗi gõ chỉ làm J tụt xuống 0,6–0,83. Ở τ = 0,6, recall đạt 79–100% cho mọi loại. Ngược lại, τ = 0,9 mà dữ liệu synthetic bắt buộc phải dùng gần như tắt hẳn so khớp mờ.

### 6.4. Chất lượng MinHash và LSH (M5, M6, M7)

**S-curve** (M5). Đây là xác suất để một cặp cùng thực thể trở thành ứng viên LSH, so giữa thực nghiệm và lý thuyết 1 − (1 − J⁴)³²:

| Dải J | Brand: số cặp | Brand: thực nghiệm | Brand: lý thuyết | Seller: số cặp | Seller: thực nghiệm | Seller: lý thuyết |
|---|--:|--:|--:|--:|--:|--:|
| [0,1; 0,2) | 1.095 | 0,010 | 0,013 | 91 | 0,022 | 0,027 |
| [0,2; 0,3) | 2.087 | 0,104 | 0,119 | 451 | 0,131 | 0,142 |
| [0,3; 0,4) | 1.516 | 0,367 | 0,361 | 991 | 0,400 | 0,398 |
| [0,4; 0,5) | 334 | 0,590 | 0,661 | 1.415 | 0,737 | 0,711 |
| [0,5; 0,6) | 660 | 0,939 | 0,942 | 2.424 | 0,931 | 0,930 |
| [0,6; 0,7) | 449 | 1,000 | 0,995 | 2.315 | 0,995 | 0,996 |
| [0,7; 1,0] | 1.578 | 1,000 | 1,000 | 2.664 | 1,000 | 1,000 |

Thực nghiệm khớp lý thuyết trong khoảng ±0,03 ở mọi dải, trừ dải brand [0,4; 0,5) lệch 0,07. Dải này chỉ có 334 cặp, nên độ lệch nằm quanh mức nhiễu thống kê (khoảng 2,7 sai số chuẩn). Từ J ≥ 0,7 trở lên, LSH không bỏ sót cặp nào. Ở dải [0,6; 0,7), brand không bỏ sót, còn seller bỏ sót 0,5% (lý thuyết là 0,4%).

**Số phép so sánh** (M5b):

| Dataset | entity_type | Số tên | Cặp ứng viên LSH | Brute-force | Tỉ lệ |
|---|---|--:|--:|--:|--:|
| pipeline | brand | 3.721 | 36.607 | 6.921.060 | **0,53%** |
| pipeline | seller | 7.732 | 3.832.088 | 29.888.046 | **12,8%** |
| benchmark | brand | 5.819 | 58.587 | 16.927.471 | 0,35% |
| benchmark | seller | 10.204 | 5.590.869 | 52.055.706 | 10,7% |

Seller có tỉ lệ cao vì khoảng 2.744 tên dạng `… official store` có chung nhiều shingle, nên J giữa chúng thường đạt 0,5–0,85. Dù vậy, toàn bộ bước load vẫn chạy xong trong **khoảng 22 giây** với ClickHouse 3 GB RAM.

**Sai số ước lượng MinHash, K = 128** (M6), tính trên cặp tên gần nhất có J < 1:

| Dataset | entity_type | Số cặp | MAE | Sai số p95 | Độ lệch chuẩn lý thuyết |
|---|---|--:|--:|--:|--:|
| pipeline | brand | 2.277 | 0,035 | 0,087 | 0,044 |
| pipeline | seller | 7.731 | 0,035 | 0,090 | 0,039 |
| benchmark | brand | 3.371 | 0,034 | 0,085 | 0,043 |
| benchmark | seller | 9.359 | 0,034 | 0,089 | 0,039 |

Với phân phối chuẩn, MAE ≈ 0,8 × độ lệch chuẩn ≈ 0,031–0,035, khớp với số đo. Ước lượng có sai số khoảng ±0,09 (p95), quá thô để so trực tiếp với ngưỡng. Vì vậy file chính chỉ dùng MinHash để **tìm ứng viên**, còn quyết định alias dựa trên **Jaccard chính xác**.

**LSH có tìm đúng tên gần nhất không** (M7). Đem 150 tên mẫu mỗi loại so brute-force với toàn bộ benchmark:

| entity_type | Mẫu | LSH ra đúng J cao nhất | Mẫu có J cao nhất ≥ τ | Trong số đó LSH tìm đúng |
|---|--:|--:|--:|--:|
| brand | 150 | 138 (92%) | 59 | **59 (100%)** |
| seller | 150 | 150 (100%) | 11 | **11 (100%)** |

LSH chỉ bỏ lỡ 12 tên gần nhất ở brand, và cả 12 đều có J < τ. Những tên này đằng nào cũng không thành alias. Phép xấp xỉ LSH **không làm mất alias nào**.

## 7. Chọn ngưỡng

- **Brand, τ = 0,6.** Trên pipeline, hai brand khác nhau giống nhau nhất chỉ có J = 0,571, nên τ = 0,6 là ngưỡng nhỏ nhất cho 0 gộp sai. Trên benchmark, 0,6 cho F1 cao nhất trong các ngưỡng có precision ≥ 0,985: tên thật đạt 0,664 với precision 1,000, tên synthetic đạt 0,800. Hạ xuống 0,5 thì F1 của tên thật tăng lên 0,782, nhưng pipeline sẽ gộp sai 1.489 brand.
- **Seller, τ = 0,9.** Hai seller synthetic khác nhau có J tới 0,857, nên chỉ từ 0,9 trở lên mới không gộp sai. Cái giá là recall của tên seller thật chỉ còn 0,314, so với 0,922 ở τ = 0,6.
- **Khi có dữ liệu crawl thật:** chạy lại file eval, có thể thay danh sách tên thật bằng một mẫu dán nhãn tay. Sau đó đổi ngưỡng trong UDF `er_tau` ở đầu `load_silver_name_alias.sql` và chạy lại file đó. Kết quả trên tên thật cho thấy τ của seller có thể hạ xuống khoảng 0,6 mà vẫn giữ precision 1,0. Brand nên giữ 0,6. Bảng audit `silver_name_alias` lưu `nn_jaccard` cho mọi tên, nên có thể thử các ngưỡng khác bằng một câu `SELECT` mà không phải chạy lại LSH.

## 8. Phân tích lỗi (M8, tại τ đang dùng)

**Gộp sai.** Benchmark có 35 trường hợp ở brand synthetic. Pipeline và tên thật không có trường hợp nào. Có ba nhóm nguyên nhân:

| Nguyên nhân | Ví dụ | J |
|---|---|--:|
| Hai thực thể synthetic chỉ cách nhau một chữ; biến thể lỗi gõ lại gần thực thể kia hơn | `Karra` (lỗi gõ của brand khác) → `Karrara` | 0,714 |
| Cùng một hậu tố nhiễu gắn vào hai brand ngắn khác nhau, nên shingle của hậu tố chiếm phần lớn tập | `Bivara Shop` ↔ `Fivara Shop`, `Kapoia Shop` ↔ `Sapoia Shop` | 0,667 |
| Biến thể bị xóa chữ của một tên ngắn trùng với phần lõi của một tên khác | `Coon` → `Cocoon`, `VAON` → `Vavaon` | 0,667 |

**Bỏ sót:**

| Trường hợp | Ví dụ | J tới tên gốc |
|---|---|--:|
| Lỗi gõ ở tên ngắn: một chữ sai làm hỏng 3–4 shingle | `Asns` / `Asus`; `Xiamoi`, `Bsaeus` (LSH không tìm được ứng viên nào) | 0,14–0,20 |
| Tên gần nhất đúng nhưng J dưới ngưỡng | `Suppor` → `Supor` (0,571); `Snhouse` → `Sunhouse` (0,5); `Trung gNuyên` → `Trung Nguyên` (0,467) | 0,47–0,57 |
| Seller thật có J từ 0,6 đến 0,86, bị ngưỡng 0,9 chặn | `baseus oofficial store` (0,857), `samsung official store hcm` (0,792), `phliips official store` (0,667) | 0,6–0,86 |
| Thêm tiền tố vào tên seller ngắn | `nhà sách canifa`: J tới `canifa` chỉ 0,357, trong khi J tới `nhà sách conen` là 0,389 | 0,36 |

Ví dụ alias **đúng** mà chỉ MinHash bắt được (khác key, J ≥ 0,6):

| Biến thể | → alias | J chính xác | J MinHash |
|---|---|--:|--:|
| Trung Nguyêên | Trung Nguyên | 0,769 | 0,734 |
| Unillever | Unilever | 0,700 | 0,734 |
| Trug Nguyên | Trung Nguyên | 0,615 | 0,648 |
| La toche-Posay | La Roche-Posay | 0,600 | 0,648 |
| cửa hàng gia dụng hong phát | cửa hàng gia dụng hoàng phát | 0,833 | 0,859 |
| samsung official store hcm | samsung official store | 0,792 | 0,773 |

## 9. Hạn chế và hướng cải thiện

**Hạn chế:**

1. **Chưa có dữ liệu crawl thật.** Tập tên thật chỉ có 50 brand và 29 seller, tổng cộng 603 dòng benchmark, nên khoảng tin cậy còn rộng. Tên synthetic lại dày đặc bất thường, khiến ngưỡng seller bị đẩy lên 0,9.
2. **Jaccard trên 3-gram chỉ đo mức trùng chuỗi:**
   - không nhận ra viết tắt (`HP` / `Hewlett-Packard`);
   - không nhận ra phiên âm hoặc tên ở hệ chữ khác (`小米` / `Xiaomi`);
   - không nhận ra tên thương mại khác hẳn nhau;
   - xử lý kém lỗi gõ ở tên ngắn.
3. **Alias là tên gần nhất, không phải tên đại diện.** Quan hệ không bắc cầu và có thể hai chiều (A ↔ B), nên `GROUP BY name_alias` chưa gộp được trọn một cụm.
4. **Gold chưa dùng `name_alias`.** `gold_dim_brand` vẫn gộp theo `brand_normalized`, còn `gold_dim_seller` gộp theo tên.
5. **Dòng silver mới chèn chưa có alias.** Sau mỗi lần `load_silver_brand.sql` / `load_silver_seller.sql`, các dòng mới có `name_alias = ''` cho tới khi chạy lại file alias.

**Hướng cải thiện** (chưa làm, vì đồ án yêu cầu MinHash và chỉ thêm, không sửa logic cũ):

- Xác minh thêm các cặp ứng viên có J trong khoảng [0,4; τ) bằng `damerauLevenshteinDistance ≤ 1`. Cách này bắt được lỗi gõ ở tên ngắn như `Supor` / `Suppor`.
- Bỏ các shingle phổ biến (kiểu IDF) như `official store`, `nhà sách` trước khi tính Jaccard của seller.
- Dùng ratio test: chỉ nhận alias khi J của tên gần nhất vượt hẳn J của tên gần thứ hai. Cách này loại được các tên synthetic dày đặc.
- Gom thành cụm bằng thành phần liên thông trên `silver_name_alias`, chọn tên nhiều sản phẩm nhất làm đại diện, rồi cho gold dùng tên đại diện đó.
- Đưa các cặp có J gần ngưỡng vào một hàng chờ để người xem xét.

## 10. Cách chạy lại

Chạy từ thư mục gốc repo (Git Bash), sau các bước silver của pipeline:

```bash
CHC="docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> -d ecommercial_warehouse --multiquery"

# 1. tạo alias (khoảng 22 s; idempotent: hai lần chạy cho checksum silver_name_alias giống hệt)
$CHC < src/python/ETL/c_silver/entity_resolution/load_silver_name_alias.sql

# 2. đánh giá (khoảng 33 s), xuất bảng Markdown M0..M8
$CHC < src/python/ETL/c_silver/entity_resolution/eval_silver_name_alias.sql > eval_output.md
```

- File eval chỉ ghi vào dataset `'benchmark'`, không đụng tới `silver_brand` / `silver_seller`.
- `run_test_pipeline.sh silver` TRUNCATE và nạp lại `silver_brand` / `silver_seller`, nên sau bước đó phải chạy lại bước 1.
- Không có Spark job nào thay đổi, nên không cần copy gì vào `spark_master`.
