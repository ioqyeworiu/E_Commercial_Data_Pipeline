-- =====================================================================================
-- ENTITY RESOLUTION CHO BRAND / SELLER BẰNG MINHASH LSH  ->  điền cột name_alias
-- =====================================================================================
-- Mục đích (TEACHER_NOTE 1.3): nguồn chỉ có tên brand/seller, cùng một thực thể có thể viết
-- nhiều kiểu (Samsung / SAMSUNG / Samsung Official / Samsnug / Samsung Store ...).
-- File này KHÔNG xóa và KHÔNG sửa bản ghi nào: chỉ điền cột name_alias của silver_brand và
-- silver_seller bằng "tên gần nhất" tìm được qua MinHash LSH. Mọi cột khác giữ nguyên.
--
-- Thuật toán (cho mỗi entity_type, trên tập tên distinct):
--   1. match_key : brand  -> brand_normalized có sẵn (Spark normalize_brand)
--                  seller -> er_match_key('seller', name): chữ thường, bỏ dấu, bỏ ký tự không phải chữ/số
--   2. shingle   : các 3-gram ký tự của '#' || match_key || '#'
--   3. MinHash   : K = 128 hàm băm, minhash_i = min(cityHash64(i, g)) trên mọi shingle g
--   4. LSH       : chia chữ ký thành b = 32 band x r = 4 hàng; hai tên là ứng viên nếu trùng
--                  ít nhất 1 band. Ngưỡng S-curve ~ (1/32)^(1/4) ~ 0.42,
--                  P(ứng viên | Jaccard s) = 1 - (1 - s^4)^32
--   5. Xác minh  : tính Jaccard CHÍNH XÁC trên tập shingle cho từng cặp ứng viên
--   6. Alias     : nn_name = tên KHÁC có Jaccard cao nhất (hòa -> nhiều sản phẩm hơn -> chữ cái).
--                  name_alias = nn_name nếu Jaccard >= tau (er_tau), ngược lại = chính tên đó.
--                  Tên cùng match_key có Jaccard = 1 nên luôn là alias của nhau.
--                  Brand vô danh ('', oem, nobrand, khongthuonghieu) không so khớp -> alias = chính nó.
--
-- Thứ tự chạy: SAU load_silver_brand.sql và load_silver_seller.sql. Chạy lại file này mỗi khi
-- nạp thêm silver_brand / silver_seller (dòng mới chèn vào có name_alias = '' cho tới lần chạy sau).
-- Idempotent: mỗi lần chạy dựng lại toàn bộ dataset 'pipeline'.
--
-- Chạy từ thư mục gốc repo (Git Bash):
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery \
--       < src/python/ETL/c_silver/entity_resolution/load_silver_name_alias.sql
--
-- Đánh giá độ chính xác: eval_silver_name_alias.sql (cùng thư mục), báo cáo: NAME_ALIAS_REPORT.md
-- =====================================================================================

-- ClickHouse chỉ có ~3 GB RAM: seller có ~3,8 triệu cặp ứng viên -> cho phép spill ra đĩa sớm
SET max_bytes_before_external_group_by = 300000000;
SET max_bytes_before_external_sort = 300000000;


-- -------------------------------------------------------------------------------------
-- 0) Migration: chỉ THÊM cột (silver_brand đã có sẵn name_alias trong silver_ddl.sql)
-- -------------------------------------------------------------------------------------
ALTER TABLE silver_brand  ADD COLUMN IF NOT EXISTS name_alias String AFTER brand_origin;
ALTER TABLE silver_seller ADD COLUMN IF NOT EXISTS name_alias String AFTER name;


-- -------------------------------------------------------------------------------------
-- 1) UDF dùng chung (eval_silver_name_alias.sql dùng lại, không chép logic)
-- -------------------------------------------------------------------------------------
-- Ngưỡng Jaccard để nhận alias, chọn theo kết quả đánh giá (xem NAME_ALIAS_REPORT.md, mục 5):
--   brand  0.6 : cặp brand khác nhau giống nhất chỉ có J = 0.571 -> 0 gộp sai trên pipeline
--   seller 0.9 : seller synthetic khác nhau tới J = 0.857 (cùng tiền tố 'nhà sách', 'official store'...)
--                -> dưới 0.9 là gộp sai hàng loạt. Với tên seller thật, 0.6 cho F1 ~0.96: nên chỉnh
--                lại khi có dữ liệu crawl thật.
CREATE OR REPLACE FUNCTION er_tau AS (etype) ->
    multiIf(etype = 'brand', 0.6, etype = 'seller', 0.9, 1.0);

-- chữ thường + bỏ dấu tiếng Việt / Latin (NFD rồi xóa dấu tổ hợp; 'đ' không tách được nên đổi tay)
CREATE OR REPLACE FUNCTION er_unaccent AS (s) ->
    replaceAll(replaceRegexpAll(normalizeUTF8NFD(lowerUTF8(s)), '\\p{M}', ''), 'đ', 'd');

-- Hậu tố không thuộc tên brand, giống _BRAND_NOISE_PATTERN của Spark normalize_brand.
-- re2 của ClickHouse không nhận '\b' như Java nên dùng nhóm biên tường minh; chạy 2 lần
-- vì nhóm biên "ăn" mất ký tự ngăn cách khi hai từ nhiễu đứng liền nhau.
CREATE OR REPLACE FUNCTION er_strip_brand_noise AS (s) ->
    replaceRegexpAll(
        replaceRegexpAll(s,
            '(^|[^\\p{L}\\p{N}_])(?:official stores|flagship store|official|offical|chinh hang)([^\\p{L}\\p{N}_]|$)', ' '),
        '(^|[^\\p{L}\\p{N}_])(?:official stores|flagship store|official|offical|chinh hang)([^\\p{L}\\p{N}_]|$)', ' ');

-- Khóa so khớp. brand: bản SQL của normalize_brand (chỉ dùng cho benchmark, pipeline dùng
-- brand_normalized có sẵn); seller: không bỏ 'shop/store/official' vì đó là một phần tên seller.
CREATE OR REPLACE FUNCTION er_match_key AS (etype, s) ->
    replaceRegexpAll(
        if(etype = 'brand',
           er_strip_brand_noise(er_unaccent(replaceRegexpAll(s, '[\\x{200B}-\\x{200D}\\x{FEFF}\\x{00A0}]', ' '))),
           er_unaccent(s)),
        '[^\\p{L}\\p{N}]', '');

-- Không so khớp mờ: khóa rỗng và brand vô danh (OEM / No Brand không phải một thương hiệu)
CREATE OR REPLACE FUNCTION er_skip_match AS (etype, k) ->
    k = '' OR (etype = 'brand' AND k IN ('oem', 'nobrand', 'khongthuonghieu', 'noname', 'unbranded'));

-- 3-gram ký tự (đếm theo code point UTF-8), '#' đánh dấu đầu/cuối để tên ngắn vẫn có shingle
CREATE OR REPLACE FUNCTION er_shingles AS (k) ->
    arrayDistinct(ngrams(concat('#', k, '#'), 3));

-- Chữ ký MinHash K = 128
CREATE OR REPLACE FUNCTION er_minhash AS (sh) ->
    arrayMap(i -> arrayMin(arrayMap(g -> cityHash64(i, g), sh)), range(128));

-- LSH: 32 band x 4 hàng; chỉ số band nằm trong hash nên bucket của các band khác nhau không lẫn
CREATE OR REPLACE FUNCTION er_lsh_bands AS (sig) ->
    arrayMap(j -> cityHash64(j, arraySlice(sig, j * 4 + 1, 4)), range(32));

-- Jaccard chính xác của hai tập shingle
CREATE OR REPLACE FUNCTION er_jaccard AS (a, b) ->
    if(length(a) + length(b) = 0, 0.,
       length(arrayIntersect(a, b)) / length(arrayDistinct(arrayConcat(a, b))));

-- Jaccard ước lượng từ chữ ký MinHash (tỉ lệ vị trí trùng)
CREATE OR REPLACE FUNCTION er_minhash_sim AS (sa, sb) ->
    arrayCount((x, y) -> x = y, sa, sb) / length(sa);

-- Cách gán alias: skip | self (không có tên nào đủ gần) | exact_key (cùng match_key) | minhash
CREATE OR REPLACE FUNCTION er_alias_method AS (skip, nn_name, nn_key, key, nn_j, tau) ->
    multiIf(skip, 'skip', nn_name = '' OR nn_j < tau, 'self', nn_key = key, 'exact_key', 'minhash');


-- -------------------------------------------------------------------------------------
-- 2) Bảng phụ. dataset = 'pipeline' (dữ liệu silver thật) | 'benchmark' (do file eval tạo)
-- -------------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver_er_input (
    dataset String,                          -- 'pipeline' | 'benchmark'
    entity_type LowCardinality(String),      -- 'brand' | 'seller'
    name String,                             -- tên như trong silver_brand.name / silver_seller.name
    match_key String,                        -- khóa đã chuẩn hóa để băm shingle
    n_products UInt64,                       -- số url_id dùng tên này (để phá hòa)
    true_label String DEFAULT '',            -- nhãn thực thể đúng (chỉ benchmark có)
    variant_type LowCardinality(String) DEFAULT '',   -- 'original' | typo_delete | ... (chỉ benchmark)
    source_name String DEFAULT '',           -- tên gốc sinh ra biến thể (chỉ benchmark)
    ingested_at DateTime('Asia/Ho_Chi_Minh') DEFAULT now()
)
ENGINE MergeTree
PARTITION BY dataset
ORDER BY (entity_type, name);

CREATE TABLE IF NOT EXISTS silver_name_alias (
    dataset String,
    entity_type LowCardinality(String),
    name String,
    match_key String,
    n_products UInt64,
    nn_name String,                          -- tên khác gần nhất qua LSH ('' nếu không có ứng viên)
    nn_match_key String,
    nn_jaccard Float64,                      -- Jaccard chính xác với nn_name
    nn_jaccard_est Float64,                  -- Jaccard ước lượng bằng MinHash
    n_candidates UInt32,                     -- số ứng viên LSH của tên này
    tau Float64,                             -- ngưỡng đã áp dụng
    alias_method LowCardinality(String),     -- skip | self | exact_key | minhash
    name_alias String,                       -- giá trị ghi vào silver_brand / silver_seller
    computed_at DateTime('Asia/Ho_Chi_Minh') DEFAULT now()
)
ENGINE MergeTree
PARTITION BY dataset
ORDER BY (entity_type, name);

-- Bảng tra cứu cho joinGet trong ALTER ... UPDATE
CREATE TABLE IF NOT EXISTS silver_name_alias_join (
    entity_type String,
    name String,
    name_alias String
)
ENGINE = Join(ANY, LEFT, entity_type, name);


-- -------------------------------------------------------------------------------------
-- 3) View có tham số: nearest neighbor qua MinHash LSH cho một dataset
--    SELECT * FROM silver_er_nearest(ds = 'pipeline')
--    (DROP + CREATE thay vì CREATE OR REPLACE: thay view đang có cần renameat2(), không chạy được
--     trên bind mount Windows -- cùng lỗi với EXCHANGE TABLES)
-- -------------------------------------------------------------------------------------
DROP VIEW IF EXISTS silver_er_nearest;

CREATE VIEW silver_er_nearest AS
WITH
    nodes AS (
        SELECT entity_type, name, match_key, n_products,
               cityHash64(entity_type, name) AS id,
               er_skip_match(entity_type, match_key) AS skip
        FROM silver_er_input
        WHERE dataset = {ds:String}
    ),
    sig AS (
        SELECT id, entity_type, er_shingles(match_key) AS sh, er_minhash(sh) AS mh
        FROM nodes
        WHERE NOT skip
    ),
    bucket AS (
        SELECT entity_type, id, arrayJoin(er_lsh_bands(mh)) AS bk
        FROM sig
    ),
    -- cặp ứng viên (a < b) trùng ít nhất 1 bucket; dùng id UInt64 thay vì chuỗi cho nhẹ RAM
    cand AS (
        SELECT a.id AS id_a, b.id AS id_b
        FROM bucket AS a
        INNER JOIN bucket AS b ON a.entity_type = b.entity_type AND a.bk = b.bk
        WHERE a.id < b.id
        GROUP BY id_a, id_b
    ),
    -- xác minh bằng Jaccard chính xác, nhân đôi thành 2 chiều (a->b, b->a)
    scored AS (
        SELECT arrayJoin([(c.id_a, c.id_b), (c.id_b, c.id_a)]) AS dir,
               er_jaccard(sa.sh, sb.sh) AS j,
               er_minhash_sim(sa.mh, sb.mh) AS j_est
        FROM cand AS c
        INNER JOIN sig AS sa ON sa.id = c.id_a
        INNER JOIN sig AS sb ON sb.id = c.id_b
    ),
    nn AS (
        SELECT tupleElement(s.dir, 1) AS id,
               count() AS n_candidates,
               -- Jaccard cao nhất -> nhiều sản phẩm hơn -> tên nhỏ hơn theo chữ cái
               argMin((o.name, o.match_key, s.j, s.j_est),
                      (-s.j, -toInt64(o.n_products), o.name)) AS best
        FROM scored AS s
        INNER JOIN nodes AS o ON o.id = tupleElement(s.dir, 2)
        GROUP BY id
    )
SELECT
    n.entity_type             AS entity_type,
    n.name                    AS name,
    n.match_key               AS match_key,
    n.n_products              AS n_products,
    n.skip                    AS skip,
    tupleElement(nn.best, 1)  AS nn_name,
    tupleElement(nn.best, 2)  AS nn_match_key,
    tupleElement(nn.best, 3)  AS nn_jaccard,
    tupleElement(nn.best, 4)  AS nn_jaccard_est,
    nn.n_candidates           AS n_candidates
FROM nodes AS n
LEFT JOIN nn ON nn.id = n.id;


-- -------------------------------------------------------------------------------------
-- 4) Đầu vào dataset 'pipeline': tên distinct trong silver_brand / silver_seller
--    n_products đếm từ silver_snapshot (một tên có thể có nhiều SK theo origin / rating)
-- -------------------------------------------------------------------------------------
ALTER TABLE silver_er_input DROP PARTITION 'pipeline';

INSERT INTO silver_er_input (dataset, entity_type, name, match_key, n_products)
SELECT 'pipeline', 'brand', d.name, d.match_key, p.n_products
FROM (SELECT name, any(brand_normalized) AS match_key FROM silver_brand GROUP BY name) AS d
LEFT JOIN (
    SELECT b.name AS name, uniqExact(s.url_id) AS n_products
    FROM silver_snapshot AS s
    INNER JOIN (SELECT DISTINCT brand_sk, name FROM silver_brand) AS b ON b.brand_sk = s.brand_sk
    GROUP BY b.name
) AS p ON p.name = d.name;

INSERT INTO silver_er_input (dataset, entity_type, name, match_key, n_products)
SELECT 'pipeline', 'seller', d.name, er_match_key('seller', d.name), p.n_products
FROM (SELECT DISTINCT name FROM silver_seller) AS d
LEFT JOIN (
    SELECT sl.name AS name, uniqExact(s.url_id) AS n_products
    FROM silver_snapshot AS s
    INNER JOIN (SELECT DISTINCT seller_sk, name FROM silver_seller) AS sl ON sl.seller_sk = s.seller_sk
    GROUP BY sl.name
) AS p ON p.name = d.name;


-- -------------------------------------------------------------------------------------
-- 5) Tính nearest neighbor + áp ngưỡng -> silver_name_alias (bảng audit)
-- -------------------------------------------------------------------------------------
ALTER TABLE silver_name_alias DROP PARTITION 'pipeline';

INSERT INTO silver_name_alias (dataset, entity_type, name, match_key, n_products, nn_name, nn_match_key,
                               nn_jaccard, nn_jaccard_est, n_candidates, tau, alias_method, name_alias)
SELECT
    'pipeline', entity_type, name, match_key, n_products, nn_name, nn_match_key,
    nn_jaccard, nn_jaccard_est, n_candidates,
    er_tau(entity_type) AS tau_,
    er_alias_method(skip, nn_name, nn_match_key, match_key, nn_jaccard, tau_) AS method_,
    if(method_ IN ('exact_key', 'minhash'), nn_name, name) AS alias_
FROM silver_er_nearest(ds = 'pipeline');


-- -------------------------------------------------------------------------------------
-- 6) Ghi name_alias vào silver_brand / silver_seller. Mutation chỉ ghi lại cột name_alias.
--    joinGet phải có tên database vì mutation chạy nền không có default database.
-- -------------------------------------------------------------------------------------
TRUNCATE TABLE silver_name_alias_join;

INSERT INTO silver_name_alias_join (entity_type, name, name_alias)
SELECT entity_type, name, name_alias
FROM silver_name_alias
WHERE dataset = 'pipeline';

ALTER TABLE silver_brand
    UPDATE name_alias = ifNull(joinGetOrNull('ecommercial_warehouse.silver_name_alias_join', 'name_alias', 'brand', name), name)
    WHERE true
SETTINGS mutations_sync = 2;

ALTER TABLE silver_seller
    UPDATE name_alias = ifNull(joinGetOrNull('ecommercial_warehouse.silver_name_alias_join', 'name_alias', 'seller', name), name)
    WHERE true
SETTINGS mutations_sync = 2;


-- -------------------------------------------------------------------------------------
-- 7) Tóm tắt
-- -------------------------------------------------------------------------------------
SELECT
    entity_type,
    count()                              AS names,
    countIf(alias_method = 'exact_key')  AS alias_exact_key,
    countIf(alias_method = 'minhash')    AS alias_minhash,
    countIf(alias_method = 'self')       AS alias_self,
    countIf(alias_method = 'skip')       AS skipped,
    sum(n_candidates) / 2                AS lsh_candidate_pairs,
    any(tau)                             AS tau
FROM silver_name_alias
WHERE dataset = 'pipeline'
GROUP BY entity_type
ORDER BY entity_type
FORMAT PrettyCompactMonoBlock;
