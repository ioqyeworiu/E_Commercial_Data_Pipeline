-- =====================================================================================
-- ĐÁNH GIÁ ĐỘ CHÍNH XÁC CỦA name_alias (MinHash LSH) CHO BRAND / SELLER
-- =====================================================================================
-- Cần chạy load_silver_name_alias.sql trước (UDF er_*, view silver_er_nearest, dataset 'pipeline').
-- File này chỉ ghi vào dataset 'benchmark' của silver_er_input / silver_name_alias, KHÔNG đụng
-- silver_brand / silver_seller. Chạy lại bao nhiêu lần cũng cho cùng kết quả (biến thể sinh bằng cityHash64).
--
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery \
--       < src/python/ETL/c_silver/entity_resolution/eval_silver_name_alias.sql > eval_output.md
--
-- Ground truth:
--   - Dữ liệu hiện có là bộ synthetic (test_data/generate_raw_product_snapshot.sql). Bộ sinh tạo
--     3.000 brand và các seller bằng ghép âm tiết, mỗi tên ứng với đúng 1 thực thể; các biến thể
--     brand (HOA / thường / ' Official' / ' Chính Hãng') đã được brand_normalized gộp. M1 kiểm tra
--     lại điều này -> nhãn đúng của một tên gốc = entity_type || ':' || match_key.
--   - Benchmark = toàn bộ tên pipeline (làm nhiễu) + ~80 tên brand/seller thật kiểu Tiki
--     + biến thể có nhãn sinh từ 300 brand, 300 seller mẫu và toàn bộ tên thật.
--
-- Chỉ số (tính trên các tên không bị skip):
--   aliased   = có nn_name và nn_jaccard >= tau  (tức name_alias != name)
--   correct   = aliased và nhãn của nn_name = nhãn của tên
--   has_dup   = trong tập còn ít nhất 1 tên khác cùng nhãn (tên này "đáng lẽ" phải có alias)
--   precision = correct / aliased ; recall = correct / has_dup ; F1
--   accuracy  = trung bình của: aliased -> correct ; không aliased -> NOT has_dup
-- =====================================================================================

SET max_bytes_before_external_group_by = 300000000;
SET max_bytes_before_external_sort = 300000000;


-- -------------------------------------------------------------------------------------
-- B) Dựng benchmark (dataset = 'benchmark')
-- -------------------------------------------------------------------------------------
ALTER TABLE silver_er_input   DROP PARTITION 'benchmark';
ALTER TABLE silver_name_alias DROP PARTITION 'benchmark';

-- B1. Bản gốc synthetic: toàn bộ tên của dataset 'pipeline'
INSERT INTO silver_er_input (dataset, entity_type, name, match_key, n_products, true_label, variant_type, source_name)
SELECT 'benchmark', entity_type, name, match_key, n_products,
       concat(entity_type, ':', match_key), 'original', name
FROM silver_er_input
WHERE dataset = 'pipeline';

-- B2. Bản gốc "thật": tên brand / seller phổ biến trên Tiki (seller viết thường như bronze)
INSERT INTO silver_er_input (dataset, entity_type, name, match_key, n_products, true_label, variant_type, source_name)
SELECT 'benchmark', etype, nm, k, 100, concat(etype, ':', k), 'original_real', nm
FROM (
    SELECT etype, nm, er_match_key(etype, nm) AS k
    FROM (
        SELECT 'brand' AS etype, arrayJoin([
            'Thiên Long', 'Biti''s', 'Điện Quang', 'Rạng Đông', 'Sunhouse', 'Kangaroo', 'Lock&Lock', 'Samsung',
            'Xiaomi', 'Philips', 'Panasonic', 'Sony', 'Vinamilk', 'Acecook', 'Unilever', 'Colgate', 'Nivea',
            'La Roche-Posay', 'Cocoon', 'Hồng Hà', 'Deli', 'Casio', 'Asus', 'Lenovo', 'Logitech', 'Anker',
            'Baseus', 'Ugreen', 'Elmich', 'Happy Cook', 'Toshiba', 'Sharp', 'Electrolux', 'Bluestone', 'Supor',
            'Tefal', 'Duy Tân', 'Kim Đồng', 'Nhã Nam', 'Trung Nguyên', 'Ensure', 'Dutch Lady', 'TH True Milk',
            'Mỹ Hảo', 'Lifebuoy', 'Pigeon', 'Moony', 'Bobby', 'Huggies', 'Kokuyo']) AS nm
        UNION ALL
        SELECT 'seller' AS etype, lowerUTF8(arrayJoin([
            'Nhà Sách Phương Nam', 'Nhà Sách Fahasa', 'Nhà Sách Kim Đồng', 'Nhà Sách Nhã Nam', 'Điện Máy Chợ Lớn',
            'Samsung Official Store', 'Xiaomi Official Store', 'Anker Official Store', 'Philips Official Store',
            'Unilever Official Store', 'Vinamilk Official Store', 'Thiên Long Official Store',
            'Sunhouse Official Store', 'Lock&Lock Official Store', 'Baseus Official Store', 'Ugreen Official Store',
            'Phúc Long Coffee & Tea', 'Shop Mẹ Và Bé Kids Plaza', 'Cửa Hàng Gia Dụng Hoàng Phát',
            'Điện Gia Dụng Bluestone', 'Tổng Kho Sỉ Đồ Gia Dụng', 'Shop Thời Trang Yody', 'Nhà Thuốc Long Châu',
            'Hasaki Beauty & Clinic', 'Bách Hóa Xanh', 'Coolmate', 'Canifa', 'Routine Vietnam', 'Elise Fashion',
            'Tiki Trading'])) AS nm
    )
)
-- bỏ tên đã có sẵn (vd 'tiki trading' có trong dữ liệu synthetic)
WHERE (etype, k) NOT IN (SELECT entity_type, match_key FROM silver_er_input WHERE dataset = 'benchmark');

-- B3. Biến thể có nhãn. Mỗi tên nguồn sinh 1 biến thể cho mỗi loại; vị trí lỗi chọn bằng cityHash64
--     trong các vị trí mà ký tự đó và ký tự sau đều là chữ cái (không đụng ký tự đầu).
--     Loại bỏ: biến thể trùng tên đã có, biến thể có match_key trùng khóa của thực thể KHÁC
--     (mơ hồ, không có nhãn đúng), biến thể trùng nhau giữa 2 nguồn khác nhãn.
INSERT INTO silver_er_input (dataset, entity_type, name, match_key, n_products, true_label, variant_type, source_name)
WITH
    src AS (
        SELECT entity_type, name, match_key, true_label
        FROM (
            SELECT entity_type, match_key, argMax(name, n_products) AS name, any(true_label) AS true_label
            FROM silver_er_input
            WHERE dataset = 'benchmark' AND variant_type = 'original' AND NOT er_skip_match(entity_type, match_key)
            GROUP BY entity_type, match_key
            ORDER BY cityHash64(entity_type, match_key, 'bench')
            LIMIT 300 BY entity_type
        )
        UNION ALL
        SELECT entity_type, name, match_key, true_label
        FROM silver_er_input
        WHERE dataset = 'benchmark' AND variant_type = 'original_real'
    ),
    gen AS (
        SELECT
            entity_type, name AS src_name, match_key AS src_key, true_label,
            arrayJoin(if(entity_type = 'brand',
                ['typo_delete', 'typo_substitute', 'typo_transpose', 'typo_insert', 'spacing_punct', 'no_diacritics', 'suffix_noise'],
                ['typo_delete', 'typo_substitute', 'typo_transpose', 'typo_insert', 'spacing_punct', 'no_diacritics', 'suffix_noise', 'prefix_noise'])) AS vtype,
            cityHash64(name, vtype) AS h,
            arrayFilter(i -> match(substringUTF8(name, i, 2), '^\\p{L}\\p{L}$'), range(2, toUInt64(lengthUTF8(name)))) AS pos_list,
            if(length(pos_list) = 0, 0, pos_list[1 + h % length(pos_list)]) AS p,
            ['a', 'e', 'i', 'o', 'u', 'n', 'r', 's', 't', 'l'] AS letters,
            1 + intDiv(h, 7) % 10 AS li,
            if(letters[li] = lowerUTF8(substringUTF8(name, p, 1)), letters[1 + li % 10], letters[li]) AS sub_c,
            multiIf(
                vtype = 'typo_delete',     if(p = 0, '', concat(substringUTF8(name, 1, p - 1), substringUTF8(name, p + 1))),
                vtype = 'typo_substitute', if(p = 0, '', concat(substringUTF8(name, 1, p - 1), sub_c, substringUTF8(name, p + 1))),
                vtype = 'typo_transpose',  if(p = 0, '', concat(substringUTF8(name, 1, p - 1), substringUTF8(name, p + 1, 1),
                                                                substringUTF8(name, p, 1), substringUTF8(name, p + 2))),
                vtype = 'typo_insert',     if(p = 0, '', concat(substringUTF8(name, 1, p), substringUTF8(name, p, 1), substringUTF8(name, p + 1))),
                vtype = 'spacing_punct',   if(p = 0, '', concat(substringUTF8(name, 1, p), [' ', '-', '.'][1 + h % 3], substringUTF8(name, p + 1))),
                vtype = 'no_diacritics',   replaceAll(replaceAll(replaceRegexpAll(normalizeUTF8NFD(name), '\\p{M}', ''), 'đ', 'd'), 'Đ', 'D'),
                vtype = 'suffix_noise',    concat(name, if(entity_type = 'brand',
                                                           [' Store', ' VN', ' Official', ' Chính Hãng', ' Shop', ' Việt Nam'],
                                                           [' vn', ' official', ' store', ' việt nam', ' hcm', ' shop'])[1 + h % 6]),
                vtype = 'prefix_noise',    concat(['shop ', 'cửa hàng ', 'nhà sách ', 'tiệm '][1 + h % 4], name),
                '') AS v,
            er_match_key(entity_type, v) AS vkey
        FROM src
    ),
    valid AS (
        SELECT entity_type, v, vkey, true_label, vtype, src_name
        FROM gen
        WHERE v != '' AND v != src_name
          AND NOT er_skip_match(entity_type, vkey)
          AND (entity_type, v) NOT IN (SELECT entity_type, name FROM silver_er_input WHERE dataset = 'benchmark')
          AND NOT (vkey != src_key
                   AND (entity_type, vkey) IN (SELECT entity_type, match_key FROM silver_er_input WHERE dataset = 'benchmark'))
    )
SELECT 'benchmark', entity_type, v, any(vkey), 1, any(true_label), any(vtype), any(src_name)
FROM valid
-- 2 biến thể từ 2 thực thể khác nhau mà ra cùng match_key (vd 'Lkuia' / 'Lkuia Official') -> mơ hồ, bỏ
WHERE (entity_type, vkey) NOT IN (SELECT entity_type, vkey FROM valid
                                  GROUP BY entity_type, vkey HAVING uniqExact(true_label) > 1)
GROUP BY entity_type, v
HAVING uniqExact(true_label) = 1;

-- B4. Chạy ĐÚNG logic của file chính (view silver_er_nearest + er_tau + er_alias_method) trên benchmark
INSERT INTO silver_name_alias (dataset, entity_type, name, match_key, n_products, nn_name, nn_match_key,
                               nn_jaccard, nn_jaccard_est, n_candidates, tau, alias_method, name_alias)
SELECT
    'benchmark', entity_type, name, match_key, n_products, nn_name, nn_match_key,
    nn_jaccard, nn_jaccard_est, n_candidates,
    er_tau(entity_type) AS tau_,
    er_alias_method(skip, nn_name, nn_match_key, match_key, nn_jaccard, tau_) AS method_,
    if(method_ IN ('exact_key', 'minhash'), nn_name, name) AS alias_
FROM silver_er_nearest(ds = 'benchmark');

-- B5. Bảng tạm gom nhãn cho các phép đo
CREATE TEMPORARY TABLE ev ENGINE = Memory AS
SELECT
    a.entity_type                                    AS entity_type,
    a.name                                           AS name,
    a.match_key                                      AS match_key,
    i.true_label                                     AS true_label,
    i.variant_type                                   AS variant_type,
    i.source_name                                    AS source_name,
    if(CAST(i.variant_type AS String) = 'original_real' OR CAST(s.variant_type AS String) = 'original_real',
       'real', 'synthetic')                          AS subset,
    g.group_size > 1                                 AS has_dup,
    a.nn_name                                        AS nn_name,
    n.true_label                                     AS nn_label,
    a.nn_jaccard                                     AS nn_jaccard,
    CAST(a.alias_method AS String) = 'skip'          AS skip,
    er_jaccard(er_shingles(a.match_key), er_shingles(s.match_key)) AS j_to_source
FROM (SELECT * FROM silver_name_alias WHERE dataset = 'benchmark') AS a
INNER JOIN (SELECT entity_type, name, true_label, variant_type, source_name
            FROM silver_er_input WHERE dataset = 'benchmark') AS i
        ON i.entity_type = a.entity_type AND i.name = a.name
LEFT JOIN (SELECT entity_type, name, variant_type, match_key
           FROM silver_er_input WHERE dataset = 'benchmark') AS s
       ON s.entity_type = i.entity_type AND s.name = i.source_name
LEFT JOIN (SELECT entity_type, name, true_label
           FROM silver_er_input WHERE dataset = 'benchmark') AS n
       ON n.entity_type = a.entity_type AND n.name = a.nn_name
LEFT JOIN (SELECT entity_type, true_label, count() AS group_size
           FROM silver_er_input
           WHERE dataset = 'benchmark' AND NOT er_skip_match(entity_type, match_key)
           GROUP BY entity_type, true_label) AS g
       ON g.entity_type = i.entity_type AND g.true_label = i.true_label;


-- -------------------------------------------------------------------------------------
-- M0. Parity: bản SQL er_match_key('brand', .) so với brand_normalized của Spark (trên bronze)
-- -------------------------------------------------------------------------------------
SELECT '### M0. Parity er_match_key(brand) vs brand_normalized (Spark)' FORMAT TSVRaw;
SELECT
    count()                                                         AS distinct_brand_strings,
    countIf(er_match_key('brand', brand) = bn)                      AS same_key,
    round(same_key / distinct_brand_strings, 6)                     AS parity,
    toString(groupArrayIf(5)((brand, bn, er_match_key('brand', brand)), er_match_key('brand', brand) != bn)) AS diff_examples
FROM (SELECT DISTINCT brand, ifNull(brand_normalized, '') AS bn FROM bronze_product_snapshot)
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M1. Ground truth của bộ sinh: mỗi brand_normalized <-> đúng 1 chỉ số brand `bi`;
--     match_key của seller là đơn ánh (không có 2 tên seller nào gộp chung khóa)
-- -------------------------------------------------------------------------------------
SELECT '### M1. Ground truth từ bộ sinh synthetic' FORMAT TSVRaw;
-- song ánh <=> keys = generator_entities = distinct_pairs
SELECT
    'brand: brand_normalized <-> bi (tính lại từ url_id)' AS check_,
    uniqExact(k)                                          AS keys,
    uniqExact(bi)                                         AS generator_entities,
    count()                                               AS distinct_pairs
FROM (
    SELECT DISTINCT
        ifNull(brand_normalized, '') AS k,
        -- cùng công thức với generate_raw_product_snapshot.sql (p = url_id - 1000000)
        toUInt32(floor(3000 * pow((cityHash64(toUInt64(url_id - 1000000), 'brand_idx') % 1000000) / 1e6, 1.7))) AS bi
    FROM bronze_product_snapshot
    WHERE url_id >= 1000000 AND ifNull(brand_normalized, '') NOT IN ('', 'oem')
)
UNION ALL
SELECT 'seller: name <-> match_key', uniqExact(name), uniqExact(match_key), count()
FROM silver_er_input
WHERE dataset = 'pipeline' AND entity_type = 'seller' AND name != ''
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M2. Dữ liệu pipeline (hard negative): alias trỏ sang key khác = gộp sai
-- -------------------------------------------------------------------------------------
SELECT '### M2. Pipeline: số alias theo ngưỡng (khác key = gộp sai theo ground truth)' FORMAT TSVRaw;
SELECT
    entity_type,
    tau,
    count()                                                                   AS names,
    countIf(nn_name != '' AND nn_jaccard >= tau AND nn_match_key = match_key)  AS alias_same_key,
    countIf(nn_name != '' AND nn_jaccard >= tau AND nn_match_key != match_key) AS false_merges,
    round(false_merges / names, 4)                                            AS false_merge_rate
FROM silver_name_alias
ARRAY JOIN [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0] AS tau
WHERE dataset = 'pipeline' AND alias_method != 'skip'
GROUP BY entity_type, tau
ORDER BY entity_type, tau
FORMAT Markdown;

SELECT '#### M2b. Phân bố Jaccard của tên gần nhất (pipeline)' FORMAT TSVRaw;
SELECT
    entity_type,
    countIf(nn_jaccard < 0.4)                        AS j_lt_040,
    countIf(nn_jaccard >= 0.4 AND nn_jaccard < 0.5)  AS j_040_050,
    countIf(nn_jaccard >= 0.5 AND nn_jaccard < 0.6)  AS j_050_060,
    countIf(nn_jaccard >= 0.6 AND nn_jaccard < 0.7)  AS j_060_070,
    countIf(nn_jaccard >= 0.7 AND nn_jaccard < 0.8)  AS j_070_080,
    countIf(nn_jaccard >= 0.8 AND nn_jaccard < 0.9)  AS j_080_090,
    countIf(nn_jaccard >= 0.9 AND nn_jaccard < 1)    AS j_090_100,
    countIf(nn_jaccard = 1)                          AS j_eq_1,
    round(maxIf(nn_jaccard, nn_jaccard < 1), 4)      AS max_j_diff_key
FROM silver_name_alias
WHERE dataset = 'pipeline' AND alias_method != 'skip'
GROUP BY entity_type
ORDER BY entity_type
FORMAT Markdown;

SELECT '#### M2c. Ví dụ cặp khác thực thể có Jaccard cao nhất (pipeline)' FORMAT TSVRaw;
SELECT entity_type, name, nn_name, round(nn_jaccard, 3) AS jaccard, round(nn_jaccard_est, 3) AS minhash_est
FROM silver_name_alias
WHERE dataset = 'pipeline' AND alias_method != 'skip' AND nn_match_key != match_key AND nn_name != ''
ORDER BY entity_type, nn_jaccard DESC, name
LIMIT 6 BY entity_type
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M3. Benchmark: precision / recall / F1 theo ngưỡng (tau = 1.0 ~ chỉ gộp cùng key, tức baseline
--     của brand_normalized / er_match_key không có MinHash)
-- -------------------------------------------------------------------------------------
SELECT '### M3. Benchmark: precision / recall / F1 theo ngưỡng' FORMAT TSVRaw;
SELECT
    entity_type,
    subset,
    tau,
    count()                                                  AS names,
    countIf(has_dup)                                         AS with_dup,
    countIf(aliased)                                         AS aliased_,
    countIf(correct)                                         AS correct_,
    countIf(aliased AND NOT correct)                         AS false_merges,
    round(correct_ / nullIf(aliased_, 0), 4)                 AS precision_,
    round(correct_ / nullIf(with_dup, 0), 4)                 AS recall_,
    round(2 * precision_ * recall_ / nullIf(precision_ + recall_, 0), 4) AS f1,
    round(avg(if(aliased, correct, NOT has_dup)), 4)         AS accuracy
FROM (
    SELECT entity_type, subset, tau, has_dup,
           nn_name != '' AND nn_jaccard >= tau        AS aliased,
           aliased AND nn_label = true_label          AS correct
    FROM ev
    ARRAY JOIN [0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0] AS tau
    WHERE NOT skip
)
GROUP BY entity_type, subset, tau
ORDER BY entity_type, subset, tau
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M4. Recall theo loại biến thể (đã resolve đúng / tổng biến thể) ở nhiều ngưỡng
-- -------------------------------------------------------------------------------------
SELECT '### M4. Recall theo loại biến thể' FORMAT TSVRaw;
SELECT
    entity_type,
    subset,
    variant_type,
    count()                                                                         AS variants,
    round(avg(j_to_source), 3)                                                      AS avg_j_to_source,
    round(countIf(nn_name != '' AND nn_jaccard >= 0.5 AND nn_label = true_label) / variants, 3) AS r_050,
    round(countIf(nn_name != '' AND nn_jaccard >= 0.6 AND nn_label = true_label) / variants, 3) AS r_060,
    round(countIf(nn_name != '' AND nn_jaccard >= 0.7 AND nn_label = true_label) / variants, 3) AS r_070,
    round(countIf(nn_name != '' AND nn_jaccard >= 0.8 AND nn_label = true_label) / variants, 3) AS r_080,
    round(countIf(nn_name != '' AND nn_jaccard >= 0.9 AND nn_label = true_label) / variants, 3) AS r_090,
    round(countIf(nn_name != '' AND nn_jaccard >= er_tau(entity_type) AND nn_label = true_label) / variants, 3) AS r_tau,
    round(countIf(nn_name != '' AND nn_jaccard >= er_tau(entity_type) AND nn_label != true_label) / variants, 3) AS wrong_tau
FROM ev
WHERE NOT skip AND variant_type NOT IN ('original', 'original_real')
GROUP BY entity_type, subset, variant_type
ORDER BY entity_type, subset, variant_type
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M5. LSH: xác suất thành ứng viên theo Jaccard (thực nghiệm vs lý thuyết 1-(1-J^4)^32)
--     trên mọi cặp cùng nhãn của benchmark; và tỉ lệ số cặp phải so sánh
-- -------------------------------------------------------------------------------------
SELECT '### M5. LSH S-curve: thực nghiệm vs lý thuyết (cặp cùng thực thể)' FORMAT TSVRaw;
WITH g AS (
    SELECT entity_type, true_label, name, er_shingles(match_key) AS sh, er_lsh_bands(er_minhash(sh)) AS bands
    FROM silver_er_input
    WHERE dataset = 'benchmark' AND NOT er_skip_match(entity_type, match_key)
)
SELECT
    entity_type,
    if(bin >= 0.9, '[0.9, 1.0]', concat('[', toString(round(bin, 1)), ', ', toString(round(bin + 0.1, 1)), ')')) AS jaccard_bin,
    count()                                           AS pairs,
    round(avg(collide), 4)                            AS p_candidate_observed,
    round(avg(theory), 4)                             AS p_candidate_theory
FROM (
    SELECT a.entity_type AS entity_type,
           er_jaccard(a.sh, b.sh)                               AS j,
           least(floor(j * 10) / 10, 0.9)                       AS bin,
           arrayExists((x, y) -> x = y, a.bands, b.bands)       AS collide,
           1 - pow(1 - pow(j, 4), 32)                           AS theory
    FROM g AS a
    INNER JOIN g AS b ON a.entity_type = b.entity_type AND a.true_label = b.true_label
    WHERE a.name < b.name
)
GROUP BY entity_type, bin
ORDER BY entity_type, bin
FORMAT Markdown;

SELECT '#### M5b. Số cặp phải so sánh: LSH vs brute-force' FORMAT TSVRaw;
SELECT
    dataset,
    entity_type,
    countIf(alias_method != 'skip')                  AS names,
    toUInt64(sum(n_candidates) / 2)                  AS lsh_candidate_pairs,
    toUInt64(names * (names - 1) / 2)                AS all_pairs,
    round(lsh_candidate_pairs / all_pairs, 5)        AS ratio
FROM silver_name_alias
GROUP BY dataset, entity_type
ORDER BY dataset, entity_type
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M6. Sai số ước lượng MinHash so với Jaccard chính xác (trên cặp tên gần nhất, J < 1)
-- -------------------------------------------------------------------------------------
SELECT '### M6. Sai số ước lượng MinHash (K = 128)' FORMAT TSVRaw;
SELECT
    dataset,
    entity_type,
    count()                                                          AS nn_pairs,
    round(avg(abs(nn_jaccard_est - nn_jaccard)), 4)                  AS mae,
    round(quantile(0.95)(abs(nn_jaccard_est - nn_jaccard)), 4)       AS p95_abs_err,
    round(avg(sqrt(nn_jaccard * (1 - nn_jaccard) / 128)), 4)         AS theory_sd
FROM silver_name_alias
WHERE nn_name != '' AND nn_jaccard < 1
GROUP BY dataset, entity_type
ORDER BY dataset, entity_type
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M7. LSH có tìm đúng tên gần nhất không? So với brute-force trên 300 tên mẫu (150 / loại)
-- -------------------------------------------------------------------------------------
SELECT '### M7. Nearest neighbor: LSH vs brute-force (300 tên mẫu)' FORMAT TSVRaw;
WITH
    u AS (
        SELECT entity_type, name, er_shingles(match_key) AS sh
        FROM silver_er_input
        WHERE dataset = 'benchmark' AND NOT er_skip_match(entity_type, match_key)
    ),
    smp AS (
        SELECT entity_type, name, sh FROM u
        ORDER BY cityHash64(entity_type, name, 'bruteforce')
        LIMIT 150 BY entity_type
    ),
    bf AS (
        SELECT smp.entity_type AS entity_type, smp.name AS name, max(er_jaccard(smp.sh, u.sh)) AS bf_j
        FROM smp
        INNER JOIN u ON u.entity_type = smp.entity_type
        WHERE u.name != smp.name
        GROUP BY entity_type, name
    )
SELECT
    bf.entity_type                                                                AS entity_type,
    count()                                                                       AS sampled,
    countIf(abs(bf.bf_j - l.nn_jaccard) < 1e-9)                                   AS lsh_found_best_j,
    round(lsh_found_best_j / sampled, 4)                                          AS agreement_all,
    countIf(bf.bf_j >= er_tau(bf.entity_type))                                    AS best_j_above_tau,
    countIf(bf.bf_j >= er_tau(bf.entity_type) AND abs(bf.bf_j - l.nn_jaccard) < 1e-9) AS found_above_tau,
    round(found_above_tau / nullIf(best_j_above_tau, 0), 4)                       AS agreement_above_tau
FROM bf
INNER JOIN (SELECT entity_type, name, nn_jaccard FROM silver_name_alias WHERE dataset = 'benchmark') AS l
        ON l.entity_type = bf.entity_type AND l.name = bf.name
GROUP BY entity_type
ORDER BY entity_type
FORMAT Markdown;


-- -------------------------------------------------------------------------------------
-- M8. Phân tích lỗi ở ngưỡng đang dùng (er_tau)
-- -------------------------------------------------------------------------------------
SELECT '### M8a. Gộp sai (alias trỏ sang thực thể khác), Jaccard cao nhất' FORMAT TSVRaw;
SELECT entity_type, subset, variant_type, name, nn_name, round(nn_jaccard, 3) AS jaccard
FROM ev
WHERE NOT skip AND nn_name != '' AND nn_jaccard >= er_tau(entity_type) AND nn_label != true_label
ORDER BY entity_type, subset = 'real' DESC, nn_jaccard DESC, name
LIMIT 8 BY entity_type
FORMAT Markdown;

SELECT '### M8b. Bỏ sót (biến thể không được gán về đúng thực thể)' FORMAT TSVRaw;
SELECT entity_type, subset, variant_type, name, source_name, round(j_to_source, 3) AS j_to_source,
       nn_name, round(nn_jaccard, 3) AS nn_jaccard
FROM ev
WHERE NOT skip AND variant_type NOT IN ('original', 'original_real')
  AND NOT (nn_name != '' AND nn_jaccard >= er_tau(entity_type) AND nn_label = true_label)
ORDER BY entity_type, subset = 'real' DESC, cityHash64(name)
LIMIT 8 BY entity_type
FORMAT Markdown;

SELECT '### M8c. Quy mô benchmark' FORMAT TSVRaw;
SELECT entity_type, subset, variant_type, count() AS names
FROM ev
GROUP BY entity_type, subset, variant_type
ORDER BY entity_type, subset, variant_type
FORMAT Markdown;
