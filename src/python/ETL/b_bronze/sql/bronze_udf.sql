-- =====================================================================================
-- Hàm chuẩn hoá tầng bronze dạng SQL UDF của ClickHouse.
-- Đây là bản dịch 1-1 của preprocessing_func/product_snapshot_norm.py và review_snapshot_norm.py
-- (các hàm Column-expression mà job Spark b_bronze dùng). Tên hàm = bronze_<tên hàm Python>.
--
-- Chạy 1 lần trước các loader (CREATE OR REPLACE nên chạy lại bao nhiêu lần cũng được):
--   docker exec -i clickhouse_server clickhouse-client --user=clickhouse --password=<pw> \
--       -d ecommercial_warehouse --multiquery < src/python/ETL/b_bronze/sql/bronze_udf.sql
-- UDF của ClickHouse là đối tượng toàn server (không thuộc database nào), giống dq_* / mart_*.
-- Hàm được "inline" lúc phân tích câu lệnh, các biểu thức con giống nhau chỉ tính 1 lần,
-- nên viết lặp biểu thức trong thân hàm không tốn thêm CPU.
--
-- Spark (regex Java) và ClickHouse (regex RE2) khác nhau ở vài chỗ. Mỗi chỗ được xử lý như sau
-- để kết quả giống hệt job Spark:
--   * Spark lower() xử lý Unicode, ClickHouse lower() chỉ ASCII      -> dùng lowerUTF8.
--   * Spark trim() chỉ bỏ dấu cách (0x20)                            -> trimBoth (cũng chỉ bỏ 0x20).
--   * Java \s = [ \t\n\x0B\f\r], RE2 \s không có \x0B (tab dọc)      -> viết rõ [\t\n\x0B\f\r ].
--   * RE2 không có lookahead (?!\p{L}) (dùng trong parse_count)     -> thay bằng (?:[^\p{L}]|$);
--     extract() chỉ lấy nhóm 1 nên việc "ăn" thêm 1 ký tự không đổi kết quả.
--   * RE2 không có cờ (?u)                                           -> chỉ giữ (?i).
--   * ClickHouse cho '.' khớp cả xuống dòng                          -> thay '.' bằng [^\n\r\x{85}\x{2028}\x{2029}]
--                                                                       (đúng tập ký tự mà '.' của Java không khớp).
--   * Java '$' khớp cả ngay trước ký tự xuống dòng CUỐI chuỗi         -> thêm (?:\r\n|[\n\r\x{85}\x{2028}\x{2029}])?
--     trước '$' ở những chỗ chuỗi còn có thể chứa các ký tự đó.
--   * Spark round() làm tròn HALF_UP, ClickHouse round() làm tròn kiểu ngân hàng (1000.5 -> 1000)
--                                                                    -> bronze_round_half_up.
--   * Spark try_cast / cast lỗi -> NULL                              -> to*OrNull.
--   * Spark ghi NULL vào cột không Nullable qua JDBC thì ClickHouse lưu giá trị mặc định ('' / 0);
--     loader ghi rõ ifNull(..., mặc định) thay vì dựa vào insert_null_as_default.
-- Khác biệt còn lại: Spark 4 bật ANSI mặc định, nên khi một chuỗi số vượt khoảng Int32 (ví dụ sold
-- 11 chữ số), job Spark DỪNG với lỗi CAST_OVERFLOW. Bản SQL không dừng mà cho NULL rồi lưu 0.
-- =====================================================================================


-- ---------------------------------------------------------------- tiện ích dùng chung
-- Ký tự vô hình (zero-width space/non-joiner/joiner, BOM, NBSP) -> ' '   (Python: [\u200b-\u200d\ufeff\u00a0])
CREATE OR REPLACE FUNCTION bronze_replace_invisible AS (s) ->
    replaceRegexpAll(s, '[\\x{200B}-\\x{200D}\\x{FEFF}\\x{A0}]', ' ');

-- Chuỗi số '4,8' / '4.8' -> 4.8 (Float64), '' -> NULL.  (Python: regexp_replace(num, ',', '.').cast('double'))
CREATE OR REPLACE FUNCTION bronze_parse_decimal AS (num) ->
    toFloat64OrNull(replaceAll(num, ',', '.'));

-- Làm tròn HALF_UP như F.round của Spark (ClickHouse round() dùng làm tròn kiểu ngân hàng cho số thực)
CREATE OR REPLACE FUNCTION bronze_round_half_up AS (x) ->
    sign(x) * floor(abs(x) + 0.5);

-- double -> int như cast('int') của Spark: cắt phần lẻ ; ngoài khoảng Int32 -> NULL (Spark ANSI: lỗi)
CREATE OR REPLACE FUNCTION bronze_double_to_int32 AS (x) ->
    if(x >= -2147483648 AND x <= 2147483647, toInt32(x), NULL);


-- ================================================================ product_snapshot_norm.py
-- normalize_price: '173.700₫' -> 173700 ; rỗng / không có chữ số / > 18 chữ số -> NULL
-- (Python: regexp_replace([^0-9]) -> try_cast decimal(18,0) ; job ép tiếp sang float)
CREATE OR REPLACE FUNCTION bronze_normalize_price AS (s) ->
    toFloat32(toDecimal64OrNull(replaceRegexpAll(s, '[^0-9]', ''), 0));

-- normalize_discount: '-20%' / '20 %' / '15,5%' -> 20 / 20 / 15.5 ; NULL / dạng lạ -> 0
CREATE OR REPLACE FUNCTION bronze_normalize_discount AS (s) ->
    toFloat32(ifNull(abs(bronze_parse_decimal(extract(
        replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''),
        '^([-+]?\\d+(?:[.,]\\d+)?)%?[\\x{85}\\x{2028}\\x{2029}]?$'))), 0.));

-- normalize_sold: định nghĩa ở dưới, sau bronze_rating_count_text (dùng chung quy tắc hậu tố k / tr).

-- normalize_title(lower=True): bỏ ký tự vô hình, ký tự đặc biệt / emoji (giữ chữ, số, khoảng trắng, - & + % . /),
-- gộp khoảng trắng, trim, chữ thường ; rỗng -> NULL
CREATE OR REPLACE FUNCTION bronze_normalize_title AS (s) ->
    nullIf(lowerUTF8(trimBoth(replaceRegexpAll(replaceRegexpAll(
        bronze_replace_invisible(s),
        '[^\\p{L}\\p{N}\\t\\n\\x0B\\f\\r \\-&+%./]', ' '),
        '[\\t\\n\\x0B\\f\\r ]+', ' '))), '');

-- normalize_brand: khoá chuẩn hoá để gộp brand (entity resolution), không dùng để hiển thị.
-- chữ thường, bỏ dấu tiếng Việt / Latin, bỏ hậu tố 'official', 'chính hãng'..., bỏ mọi ký tự không phải chữ/số.
-- "Levi's" -> 'levis', 'H&M' -> 'hm', 'Elnera Chính Hãng' -> 'elnera' ; rỗng -> NULL
-- Chuỗi dịch giống hệt _VI_ACCENTED / _VI_PLAIN trong Python (17 a, 11 e, 5 i, 17 o, 11 u, 5 y, d, aeioucn).
-- \b của RE2 là ranh giới từ ASCII, giống \b của Java 21 (JDK >= 19) mà Spark 4.2 đang chạy.
CREATE OR REPLACE FUNCTION bronze_normalize_brand AS (s) ->
    nullIf(replaceRegexpAll(replaceRegexpAll(replaceRegexpAll(
        translateUTF8(
            lowerUTF8(trimBoth(bronze_replace_invisible(s))),
            'àáảãạăằắẳẵặâầấẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôồốổỗộơờớởỡợùúủũụưừứửữựỳýỷỹỵđäëïöüçñ',
            'aaaaaaaaaaaaaaaaaeeeeeeeeeeeiiiiiooooooooooooooooouuuuuuuuuuuyyyyydaeioucn'),
        '\\p{M}', ''),                                                   -- dấu tổ hợp (NFD)
        '\\b(?:official stores|flagship store|official|offical|chinh hang)\\b', ' '),
        '[^\\p{L}\\p{N}]', ''), '');

-- Phần chung của normalize_warranty: bỏ ký tự vô hình, gộp khoảng trắng, trim, chữ thường
CREATE OR REPLACE FUNCTION bronze_warranty_text AS (s) ->
    lowerUTF8(trimBoth(replaceRegexpAll(bronze_replace_invisible(s), '[\\t\\n\\x0B\\f\\r ]+', ' ')));

-- normalize_warranty: NULL / rỗng / '-', '0', 'N/A', 'none', 'không bảo hành', 'ko'... -> 'không' ; còn lại giữ nguyên
CREATE OR REPLACE FUNCTION bronze_normalize_warranty AS (s) ->
    if(bronze_warranty_text(ifNull(s, '')) = ''
           OR match(bronze_warranty_text(ifNull(s, '')),
                    '(?i)^(?:-+|0|n/?a|null|none|no|không|không có|không bảo hành|ko|k)[\\x{85}\\x{2028}\\x{2029}]?$'),
       'không',
       bronze_warranty_text(s));

-- normalize_rating: '4.8' / '4,8' / '4.8/5' / '4.8 sao' -> 4.8 ; NULL / dạng lạ / ngoài [0, 5] -> 0
CREATE OR REPLACE FUNCTION bronze_normalize_rating AS (s) ->
    toFloat32(ifNull(
        if(bronze_parse_decimal(extract(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''), '^(\\d+(?:[.,]\\d+)?)')) BETWEEN 0 AND 5,
           bronze_parse_decimal(extract(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''), '^(\\d+(?:[.,]\\d+)?)')),
           NULL),
        0.));

-- Phần chung của normalize_rating_count: bỏ khoảng trắng, chữ thường
CREATE OR REPLACE FUNCTION bronze_rating_count_text AS (s) ->
    lowerUTF8(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''));

-- normalize_rating_count: '56 đánh giá' -> 56 ; '(9.9k+ đánh giá)' -> 9900 ; '(5.6tr+ đánh giá)' -> 5600000 ; NULL / rỗng -> 0
-- Thứ tự ưu tiên giống Python: hậu tố triệu ('tr', khớp cả 'triệu') -> hậu tố nghìn (k|nghìn|ngàn) -> ghép mọi chữ số.
CREATE OR REPLACE FUNCTION bronze_normalize_rating_count AS (s) ->
    ifNull(bronze_double_to_int32(coalesce(
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)tr')) * 1000000),
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)(?:k|nghìn|ngàn)')) * 1000),
        toFloat64OrNull(replaceRegexpAll(bronze_rating_count_text(s), '[^0-9]', '')),
        0.)), 0);

-- normalize_sold: '1.234' / 'Đã bán 56' -> 1234 / 56 ; '1k' / '1.2k' / '10k+' -> 1000 / 1200 / 10000 ;
-- '1tr' -> 1000000 ; NULL / rỗng / không có chữ số -> 0.  Cùng quy tắc với bronze_normalize_rating_count.
-- (Sửa 2026-11-28: bản cũ chỉ ghép chữ số nên '1k' thành 1, '2.3k' thành 23.)
CREATE OR REPLACE FUNCTION bronze_normalize_sold AS (s) ->
    ifNull(bronze_double_to_int32(coalesce(
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)tr')) * 1000000),
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)(?:k|nghìn|ngàn)')) * 1000),
        toFloat64OrNull(replaceRegexpAll(bronze_rating_count_text(s), '[^0-9]', '')),
        0.)), 0);


-- ================================================================ review_snapshot_norm.py
-- to_hours: 'đã tham gia 7 năm' -> 61320 ; thứ tự kiểm tra đơn vị: năm, tháng, tuần, ngày, giờ, phút ; không parse được -> NULL
-- (Python dùng s.contains(kw) theo đúng thứ tự trong UNIT_HOURS)
CREATE OR REPLACE FUNCTION bronze_to_hours AS (s) ->
    toFloat64OrNull(extract(lowerUTF8(trimBoth(s)), '(\\d+)'))
    * multiIf(position(lowerUTF8(trimBoth(s)), 'năm') > 0,   8760.,
              position(lowerUTF8(trimBoth(s)), 'tháng') > 0, 730.,
              position(lowerUTF8(trimBoth(s)), 'tuần') > 0,  168.,
              position(lowerUTF8(trimBoth(s)), 'ngày') > 0,  24.,
              position(lowerUTF8(trimBoth(s)), 'giờ') > 0,   1.,
              position(lowerUTF8(trimBoth(s)), 'phút') > 0,  1. / 60,
              NULL);

-- parse_count: '353 đánh giá' -> 353 ; '1.2k lượt cảm ơn' -> 1200 ; '2 triệu' -> 2000000 ; rỗng / không có số -> 0
-- Hậu tố phải đứng riêng sau số: Python dùng lookahead (?!\p{L}), ở đây là (?:[^\p{L}]|$).
CREATE OR REPLACE FUNCTION bronze_parse_count AS (s) ->
    ifNull(bronze_double_to_int32(coalesce(
        bronze_round_half_up(bronze_parse_decimal(extract(lowerUTF8(trimBoth(s)),
            '(\\d+(?:[.,]\\d+)?)[\\t\\n\\x0B\\f\\r ]*(?:tr|triệu)(?:[^\\p{L}]|$)')) * 1000000),
        bronze_round_half_up(bronze_parse_decimal(extract(lowerUTF8(trimBoth(s)),
            '(\\d+(?:[.,]\\d+)?)[\\t\\n\\x0B\\f\\r ]*(?:k|nghìn|ngàn)(?:[^\\p{L}]|$)')) * 1000),
        toFloat64OrNull(extract(replaceRegexpAll(lowerUTF8(trimBoth(s)), '[.,]', ''), '(\\d+)')),
        0.)), 0);

-- parse_star_score: '5' -> 5 ; rỗng / không có số -> 0
CREATE OR REPLACE FUNCTION bronze_parse_star_score AS (s) ->
    ifNull(toInt32OrNull(extract(trimBoth(s), '(\\d+)')), 0);

-- clean_comment: chữ thường, bỏ chuỗi '\n' '\r' '\t' dạng văn bản, bỏ dấu câu / emoji, gộp khoảng trắng.
-- 'Êm chân! Bền!' -> 'êm chân bền'
CREATE OR REPLACE FUNCTION bronze_clean_comment AS (s) ->
    trimBoth(replaceRegexpAll(replaceRegexpAll(replaceRegexpAll(
        lowerUTF8(s),
        '\\\\[nrt]', ' '),
        '[^\\p{L}\\p{M}\\p{N}\\t\\n\\x0B\\f\\r ]', ' '),
        '[\\t\\n\\x0B\\f\\r ]+', ' '));

-- Hàm fix(x) bên trong clean_prod_properties: 'Size: size 37' -> 'size: 37' (bỏ tên khoá lặp lại ở đầu giá trị)
-- Regex giá trị mô phỏng đúng '.' và '$' của Java: '.' không khớp ký tự xuống dòng, '$' khớp cả trước
-- ký tự xuống dòng cuối chuỗi.
CREATE OR REPLACE FUNCTION bronze_fix_prod_property AS (x) ->
    if(position(x, ':') > 0,
       concat(
           lowerUTF8(trimBoth(extract(x, '^([^:]*):'))),
           ': ',
           if(startsWith(lowerUTF8(trimBoth(extract(x, '^[^:]*:[\\t\\n\\x0B\\f\\r ]*([^\\n\\r\\x{85}\\x{2028}\\x{2029}]*)(?:\\r\\n|[\\n\\r\\x{85}\\x{2028}\\x{2029}])?$'))),
                         concat(lowerUTF8(trimBoth(extract(x, '^([^:]*):'))), ' ')),
              trimBoth(substringUTF8(
                  lowerUTF8(trimBoth(extract(x, '^[^:]*:[\\t\\n\\x0B\\f\\r ]*([^\\n\\r\\x{85}\\x{2028}\\x{2029}]*)(?:\\r\\n|[\\n\\r\\x{85}\\x{2028}\\x{2029}])?$'))),
                  lengthUTF8(lowerUTF8(trimBoth(extract(x, '^([^:]*):')))) + 2,
                  lengthUTF8(lowerUTF8(trimBoth(extract(x, '^[^:]*:[\\t\\n\\x0B\\f\\r ]*([^\\n\\r\\x{85}\\x{2028}\\x{2029}]*)(?:\\r\\n|[\\n\\r\\x{85}\\x{2028}\\x{2029}])?$')))))),
              lowerUTF8(trimBoth(extract(x, '^[^:]*:[\\t\\n\\x0B\\f\\r ]*([^\\n\\r\\x{85}\\x{2028}\\x{2029}]*)(?:\\r\\n|[\\n\\r\\x{85}\\x{2028}\\x{2029}])?$'))))),
       lowerUTF8(trimBoth(x)));

-- clean_prod_properties: '["màu: đen","size: size 37 =23.5cm"]' -> 'màu: đen, size: 37 =23.5cm' ; '[]' / NULL / JSON lỗi -> NULL
-- arrayDistinct giữ thứ tự xuất hiện đầu tiên như array_distinct. Nó bỏ phần tử NULL còn Spark thì giữ,
-- nhưng concat_ws của Spark cũng bỏ NULL, nên chuỗi lưu xuống bronze vẫn giống nhau.
CREATE OR REPLACE FUNCTION bronze_clean_prod_properties AS (s) ->
    nullIf(arrayStringConcat(
        arrayDistinct(arrayMap(_prop -> bronze_fix_prod_property(_prop), JSONExtract(s, 'Array(Nullable(String))'))),
        ', '), '');


-- ---------------------------------------------------------------- dữ liệu đến muộn (sql/daily, f_late_data)
-- Hai hàm này KHÔNG dịch từ Python. Chúng chia raw thành 2 luồng không giao nhau:
--   loader bronze theo ngày (b_bronze/sql/daily) nạp dòng KHÔNG muộn,
--   f_late_data nạp dòng muộn.

-- Ngày quan sát: đọc observed_at giống hệt cột observed_at của bronze (chuỗi không có offset hiểu là UTC),
-- rồi lấy ngày theo giờ Việt Nam. Không đọc được -> NULL.
CREATE OR REPLACE FUNCTION bronze_observed_date AS (observed_at) ->
    toDate(parseDateTimeBestEffortOrNull(observed_at, 'UTC'), 'Asia/Ho_Chi_Minh');

-- Dòng đến muộn: ngày ClickHouse nhận dòng (toDate(ingested_at), ingested_at là giờ Việt Nam) sau ngày quan sát.
-- observed_at không đọc được -> 0 (không tính là muộn, đi luồng theo ngày).
CREATE OR REPLACE FUNCTION bronze_is_late AS (observed_at, ingested_at) ->
    ifNull(toDate(ingested_at) > bronze_observed_date(observed_at), 0);
