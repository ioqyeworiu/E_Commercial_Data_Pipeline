-- Hàm chuẩn hoá bronze dạng SQL UDF, dịch 1-1 từ preprocessing_func


-- ---- tiện ích dùng chung ---- ký tự vô hình thành dấu cách
CREATE OR REPLACE FUNCTION bronze_replace_invisible AS (s) ->
    replaceRegexpAll(s, '[\\x{200B}-\\x{200D}\\x{FEFF}\\x{A0}]', ' ');

-- Chuỗi số 4,8 hoặc 4.8 thành 4.8 (Float64), rỗng thành NULL
CREATE OR REPLACE FUNCTION bronze_parse_decimal AS (num) ->
    toFloat64OrNull(replaceAll(num, ',', '.'));

-- Làm tròn HALF_UP như F.round của Spark
CREATE OR REPLACE FUNCTION bronze_round_half_up AS (x) ->
    sign(x) * floor(abs(x) + 0.5);

-- double sang int như cast int của Spark, ngoài Int32 thành NULL
CREATE OR REPLACE FUNCTION bronze_double_to_int32 AS (x) ->
    if(x >= -2147483648 AND x <= 2147483647, toInt32(x), NULL);


-- ==== product_snapshot_norm.py ==== normalize_price
CREATE OR REPLACE FUNCTION bronze_normalize_price AS (s) ->
    toFloat32(toDecimal64OrNull(replaceRegexpAll(s, '[^0-9]', ''), 0));

-- normalize_discount: -20% thành 20, dạng lạ thành 0
CREATE OR REPLACE FUNCTION bronze_normalize_discount AS (s) ->
    toFloat32(ifNull(abs(bronze_parse_decimal(extract(
        replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''),
        '^([-+]?\\d+(?:[.,]\\d+)?)%?[\\x{85}\\x{2028}\\x{2029}]?$'))), 0.));

-- normalize_sold định nghĩa ở dưới, sau bronze_rating_count_text

-- normalize_title: bỏ ký tự đặc biệt, gộp khoảng trắng, chữ thường
CREATE OR REPLACE FUNCTION bronze_normalize_title AS (s) ->
    nullIf(lowerUTF8(trimBoth(replaceRegexpAll(replaceRegexpAll(
        bronze_replace_invisible(s),
        '[^\\p{L}\\p{N}\\t\\n\\x0B\\f\\r \\-&+%./]', ' '),
        '[\\t\\n\\x0B\\f\\r ]+', ' '))), '');

-- normalize_brand: khoá chuẩn hoá để gộp brand, không để hiển thị
CREATE OR REPLACE FUNCTION bronze_normalize_brand AS (s) ->
    nullIf(replaceRegexpAll(replaceRegexpAll(replaceRegexpAll(
        translateUTF8(
            lowerUTF8(trimBoth(bronze_replace_invisible(s))),
            'àáảãạăằắẳẵặâầấẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôồốổỗộơờớởỡợùúủũụưừứửữựỳýỷỹỵđäëïöüçñ',
            'aaaaaaaaaaaaaaaaaeeeeeeeeeeeiiiiiooooooooooooooooouuuuuuuuuuuyyyyydaeioucn'),
        '\\p{M}', ''),                                                   -- dấu tổ hợp (NFD)
        '\\b(?:official stores|flagship store|official|offical|chinh hang)\\b', ' '),
        '[^\\p{L}\\p{N}]', ''), '');

-- Phần chung của normalize_warranty
CREATE OR REPLACE FUNCTION bronze_warranty_text AS (s) ->
    lowerUTF8(trimBoth(replaceRegexpAll(bronze_replace_invisible(s), '[\\t\\n\\x0B\\f\\r ]+', ' ')));

-- normalize_warranty: các dạng không bảo hành thành không
CREATE OR REPLACE FUNCTION bronze_normalize_warranty AS (s) ->
    if(bronze_warranty_text(ifNull(s, '')) = ''
           OR match(bronze_warranty_text(ifNull(s, '')),
                    '(?i)^(?:-+|0|n/?a|null|none|no|không|không có|không bảo hành|ko|k)[\\x{85}\\x{2028}\\x{2029}]?$'),
       'không',
       bronze_warranty_text(s));

-- normalize_rating: 4.8, 4,8, 4.8/5 thành 4.8, dạng lạ thành 0
CREATE OR REPLACE FUNCTION bronze_normalize_rating AS (s) ->
    toFloat32(ifNull(
        if(bronze_parse_decimal(extract(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''), '^(\\d+(?:[.,]\\d+)?)')) BETWEEN 0 AND 5,
           bronze_parse_decimal(extract(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''), '^(\\d+(?:[.,]\\d+)?)')),
           NULL),
        0.));

-- Phần chung của normalize_rating_count: bỏ khoảng trắng, chữ thường
CREATE OR REPLACE FUNCTION bronze_rating_count_text AS (s) ->
    lowerUTF8(replaceRegexpAll(s, '[\\t\\n\\x0B\\f\\r ]+', ''));

-- normalize_rating_count: 56 đánh giá thành 56, 9.9k+ thành 9900
CREATE OR REPLACE FUNCTION bronze_normalize_rating_count AS (s) ->
    ifNull(bronze_double_to_int32(coalesce(
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)tr')) * 1000000),
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)(?:k|nghìn|ngàn)')) * 1000),
        toFloat64OrNull(replaceRegexpAll(bronze_rating_count_text(s), '[^0-9]', '')),
        0.)), 0);

-- normalize_sold: hiểu hậu tố k và tr, rỗng thành 0
CREATE OR REPLACE FUNCTION bronze_normalize_sold AS (s) ->
    ifNull(bronze_double_to_int32(coalesce(
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)tr')) * 1000000),
        bronze_round_half_up(bronze_parse_decimal(extract(bronze_rating_count_text(s), '(\\d+(?:[.,]\\d+)?)(?:k|nghìn|ngàn)')) * 1000),
        toFloat64OrNull(replaceRegexpAll(bronze_rating_count_text(s), '[^0-9]', '')),
        0.)), 0);


-- ==== review_snapshot_norm.py ==== to_hours: thời lượng ra giờ
CREATE OR REPLACE FUNCTION bronze_to_hours AS (s) ->
    toFloat64OrNull(extract(lowerUTF8(trimBoth(s)), '(\\d+)'))
    * multiIf(position(lowerUTF8(trimBoth(s)), 'năm') > 0,   8760.,
              position(lowerUTF8(trimBoth(s)), 'tháng') > 0, 730.,
              position(lowerUTF8(trimBoth(s)), 'tuần') > 0,  168.,
              position(lowerUTF8(trimBoth(s)), 'ngày') > 0,  24.,
              position(lowerUTF8(trimBoth(s)), 'giờ') > 0,   1.,
              position(lowerUTF8(trimBoth(s)), 'phút') > 0,  1. / 60,
              NULL);

-- parse_count: 1.2k lượt cảm ơn thành 1200, rỗng thành 0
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

-- clean_comment: chữ thường, bỏ dấu câu và emoji, gộp khoảng trắng
CREATE OR REPLACE FUNCTION bronze_clean_comment AS (s) ->
    trimBoth(replaceRegexpAll(replaceRegexpAll(replaceRegexpAll(
        lowerUTF8(s),
        '\\\\[nrt]', ' '),
        '[^\\p{L}\\p{M}\\p{N}\\t\\n\\x0B\\f\\r ]', ' '),
        '[\\t\\n\\x0B\\f\\r ]+', ' '));

-- fix(x) của clean_prod_properties: bỏ tên khoá lặp ở đầu giá trị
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

-- clean_prod_properties: mảng JSON thành chuỗi nối bằng dấu phẩy
CREATE OR REPLACE FUNCTION bronze_clean_prod_properties AS (s) ->
    nullIf(arrayStringConcat(
        arrayDistinct(arrayMap(_prop -> bronze_fix_prod_property(_prop), JSONExtract(s, 'Array(Nullable(String))'))),
        ', '), '');


-- ---- dữ liệu đến muộn ---- chia raw thành luồng đúng hạn và muộn

-- Ngày quan sát theo giờ Việt Nam, không đọc được thành NULL
CREATE OR REPLACE FUNCTION bronze_observed_date AS (observed_at) ->
    toDate(parseDateTimeBestEffortOrNull(observed_at, 'UTC'), 'Asia/Ho_Chi_Minh');

-- Dòng muộn: ngày nhận sau ngày quan sát
CREATE OR REPLACE FUNCTION bronze_is_late AS (observed_at, ingested_at) ->
    ifNull(toDate(ingested_at) > bronze_observed_date(observed_at), 0);
