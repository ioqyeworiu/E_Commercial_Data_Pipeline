-- Bảng dq_check_result + hàm dùng chung. Chạy trước 01..05

CREATE TABLE IF NOT EXISTS dq_check_result(
    run_id String,
    run_at DATETIME('Asia/Ho_Chi_Minh') DEFAULT now(),
    layer LowCardinality(String),            -- raw | bronze | silver | gold | cross
    table_name LowCardinality(String),
    check_id LowCardinality(String),         -- R03, B01, ... (xem đầu mỗi file)
    check_name String,
    dq_dimension LowCardinality(String),     -- volume | timeliness | completeness | validity | uniqueness
                                             -- | consistency | integrity | accuracy | reconciliation
    column_name String,                      -- cột / biến thể của check ; '' nếu check cả dòng
    scope LowCardinality(String),            -- real | test | all
    total_rows UInt64,                       -- mẫu số (số dòng / số khóa / số ngày ... được kiểm tra)
    failed_rows UInt64,                      -- số phần tử vi phạm
    measured_value Float64,
    unit LowCardinality(String),
    warn_threshold Float64,
    fail_threshold Float64,
    status LowCardinality(String) DEFAULT multiIf(
        fail_threshold < 0, 'INFO',
        measured_value > fail_threshold, 'FAIL',
        measured_value > warn_threshold, 'WARN',
        'PASS'),
    sample_value String,                     -- ví dụ giá trị lỗi để debug
    note String
)
ENGINE MergeTree
PARTITION BY toYYYYMM(run_at)
ORDER BY (run_at, layer, table_name, check_id, column_name, scope);



-- ---- HÀM DÙNG CHUNG ---- (SQL UDF toàn server)

-- Phân loại dòng theo nguồn: bộ dữ liệu test luôn có url_id >= 1.000.000
CREATE OR REPLACE FUNCTION dq_scope AS (id) -> if(id >= 1000000, 'test', 'real');

-- % lỗi, không làm tròn để 1 dòng lỗi vẫn ra FAIL
CREATE OR REPLACE FUNCTION dq_pct AS (failed, total) -> if(total = 0, 0., failed * 100. / total);

-- Giá trị mẫu, để trống khi không có lỗi
CREATE OR REPLACE FUNCTION dq_sample AS (failed, s) -> if(failed = 0, '', toString(s));

-- Ô văn bản trong báo cáo: cắt theo ký tự, đổi dấu sổ dọc
CREATE OR REPLACE FUNCTION dq_cell AS (s, n) -> leftUTF8(replaceRegexpAll(replaceAll(s, '|', '¦'), '[\\r\\n\\t]+', ' '), n);

-- Ô raw bị coi là thiếu: rỗng hoặc chuỗi giữ chỗ
CREATE OR REPLACE FUNCTION dq_missing AS (s) ->
    upper(trimBoth(s)) IN ('', 'NULL', 'NAN', 'NONE', 'N/A', 'UNDEFINED', '[]');

-- Đọc observed_at dạng ISO-8601, lỗi thành NULL
CREATE OR REPLACE FUNCTION dq_ts AS (s) -> parseDateTime64BestEffortOrNull(s, 6, 'Asia/Ho_Chi_Minh');

-- Giá trị kỳ vọng của bộ đếm dạng chữ, tính độc lập với Spark
CREATE OR REPLACE FUNCTION dq_expected_count AS (s) -> multiIf(
    match(lowerUTF8(s), '[0-9]([.,][0-9]+)?\\s*(tr|triệu)'),
        round(toFloat64OrZero(replaceOne(extract(lowerUTF8(s), '([0-9]+(?:[.,][0-9]+)?)\\s*(?:tr|triệu)'), ',', '.')) * 1000000),
    match(lowerUTF8(s), '[0-9]([.,][0-9]+)?\\s*(k|nghìn|ngàn)'),
        round(toFloat64OrZero(replaceOne(extract(lowerUTF8(s), '([0-9]+(?:[.,][0-9]+)?)\\s*(?:k|nghìn|ngàn)'), ',', '.')) * 1000),
    toFloat64OrZero(replaceRegexpAll(s, '[^0-9]', '')));

-- Số giờ kỳ vọng của chuỗi thời lượng review (như to_hours)
CREATE OR REPLACE FUNCTION dq_hours AS (s) ->
    toFloat64OrNull(extract(lowerUTF8(s), '([0-9]+)')) * multiIf(
        position(lowerUTF8(s), 'năm') > 0, 8760.,
        position(lowerUTF8(s), 'tháng') > 0, 730.,
        position(lowerUTF8(s), 'tuần') > 0, 168.,
        position(lowerUTF8(s), 'ngày') > 0, 24.,
        position(lowerUTF8(s), 'giờ') > 0, 1.,
        position(lowerUTF8(s), 'phút') > 0, 1. / 60,
        NULL);

-- Khóa so khớp tên brand / seller, tìm tên chưa được gộp
CREATE OR REPLACE FUNCTION dq_name_key AS (s) -> replaceRegexpAll(
    replaceRegexpAll(
        replaceRegexpAll(
            translateUTF8(lowerUTF8(trimBoth(s)),
                'àáảãạăằắẳẵặâầấẩẫậèéẻẽẹêềếểễệìíỉĩịòóỏõọôồốổỗộơờớởỡợùúủũụưừứửữựỳýỷỹỵđäëïöüçñ',
                'aaaaaaaaaaaaaaaaaeeeeeeeeeeeiiiiiooooooooooooooooouuuuuuuuuuuyyyyydaeioucn'),
            '\\p{M}', ''),                                   -- dấu ở dạng tổ hợp (NFD)
        '\\b(official stores?|flagship store|official|offical|chinh hang)\\b', ' '),
    '[^\\p{L}\\p{N}]', '');
