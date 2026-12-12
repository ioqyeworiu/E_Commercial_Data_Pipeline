-- Entity resolution brand / seller bằng MinHash LSH, chỉ điền name_alias

-- Cho spill ra đĩa sớm (ClickHouse chỉ ~3 GB RAM)
SET max_bytes_before_external_group_by = 300000000;
SET max_bytes_before_external_sort = 300000000;


-- ---- 0) Migration: chỉ thêm cột name_alias ----
ALTER TABLE silver_brand  ADD COLUMN IF NOT EXISTS name_alias String AFTER brand_origin;
ALTER TABLE silver_seller ADD COLUMN IF NOT EXISTS name_alias String AFTER name;


-- ---- 1) UDF dùng chung ---- ngưỡng Jaccard: brand 0.6, seller 0.9
CREATE OR REPLACE FUNCTION er_tau AS (etype) ->
    multiIf(etype = 'brand', 0.6, etype = 'seller', 0.9, 1.0);

-- Chữ thường + bỏ dấu tiếng Việt / Latin
CREATE OR REPLACE FUNCTION er_unaccent AS (s) ->
    replaceAll(replaceRegexpAll(normalizeUTF8NFD(lowerUTF8(s)), '\\p{M}', ''), 'đ', 'd');

-- Bỏ hậu tố nhiễu của brand, chạy 2 lần
CREATE OR REPLACE FUNCTION er_strip_brand_noise AS (s) ->
    replaceRegexpAll(
        replaceRegexpAll(s,
            '(^|[^\\p{L}\\p{N}_])(?:official stores|flagship store|official|offical|chinh hang)([^\\p{L}\\p{N}_]|$)', ' '),
        '(^|[^\\p{L}\\p{N}_])(?:official stores|flagship store|official|offical|chinh hang)([^\\p{L}\\p{N}_]|$)', ' ');

-- Khóa so khớp theo loại (brand hoặc seller)
CREATE OR REPLACE FUNCTION er_match_key AS (etype, s) ->
    replaceRegexpAll(
        if(etype = 'brand',
           er_strip_brand_noise(er_unaccent(replaceRegexpAll(s, '[\\x{200B}-\\x{200D}\\x{FEFF}\\x{00A0}]', ' '))),
           er_unaccent(s)),
        '[^\\p{L}\\p{N}]', '');

-- Không so khớp mờ khóa rỗng và brand vô danh
CREATE OR REPLACE FUNCTION er_skip_match AS (etype, k) ->
    k = '' OR (etype = 'brand' AND k IN ('oem', 'nobrand', 'khongthuonghieu', 'noname', 'unbranded'));

-- 3-gram ký tự, dấu # đánh dấu đầu và cuối
CREATE OR REPLACE FUNCTION er_shingles AS (k) ->
    arrayDistinct(ngrams(concat('#', k, '#'), 3));

-- Chữ ký MinHash K = 128
CREATE OR REPLACE FUNCTION er_minhash AS (sh) ->
    arrayMap(i -> arrayMin(arrayMap(g -> cityHash64(i, g), sh)), range(128));

-- LSH: 32 band x 4 hàng
CREATE OR REPLACE FUNCTION er_lsh_bands AS (sig) ->
    arrayMap(j -> cityHash64(j, arraySlice(sig, j * 4 + 1, 4)), range(32));

-- Jaccard chính xác của hai tập shingle
CREATE OR REPLACE FUNCTION er_jaccard AS (a, b) ->
    if(length(a) + length(b) = 0, 0.,
       length(arrayIntersect(a, b)) / length(arrayDistinct(arrayConcat(a, b))));

-- Jaccard ước lượng từ chữ ký MinHash (tỉ lệ vị trí trùng)
CREATE OR REPLACE FUNCTION er_minhash_sim AS (sa, sb) ->
    arrayCount((x, y) -> x = y, sa, sb) / length(sa);

-- Cách gán alias: skip, self, exact_key, minhash
CREATE OR REPLACE FUNCTION er_alias_method AS (skip, nn_name, nn_key, key, nn_j, tau) ->
    multiIf(skip, 'skip', nn_name = '' OR nn_j < tau, 'self', nn_key = key, 'exact_key', 'minhash');


-- ---- 2) Bảng phụ, dataset pipeline hoặc benchmark ----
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


-- ---- 3) View có tham số: nearest neighbor qua MinHash LSH ----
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
    -- Cặp ứng viên trùng ít nhất 1 bucket, dùng id UInt64 cho nhẹ RAM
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


-- ---- 4) Đầu vào dataset pipeline ----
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


-- ---- 5) Nearest neighbor + ngưỡng vào silver_name_alias ----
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


-- ---- 6) Ghi name_alias vào silver_brand / silver_seller ----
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


-- ---- 7) Tóm tắt ----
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
