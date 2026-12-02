"""
Kiểm tra tương đương từng hàm: hàm Python/Spark trong preprocessing_func/  <->  UDF ClickHouse trong bronze_udf.sql.

Dữ liệu test tổng hợp (10 triệu dòng) chỉ có vài dạng chuỗi lặp lại. Script này đưa CÙNG một bộ chuỗi "khó"
(chữ hoa tiếng Việt, NFD, emoji, ký tự vô hình, 1.0005k, xuống dòng, JSON lỗi...) qua cả hai bên rồi so
GIÁ TRỊ SẼ ĐƯỢC LƯU vào bronze (sau khi ép kiểu như job, NULL ở cột không Nullable -> '' / 0).

Chạy bằng Spark local, không cần worker. Ví dụ dùng container tạm, mount b_bronze chỉ đọc:
  docker run --rm --network clickhouse-net -m 1g --cpus 1 -e CLICKHOUSE_PASSWORD=<pw> \
    -v "<repo>/src/python/ETL/b_bronze:/work:ro" -w /work \
    spark-custom:4.2.0-scala2.13-java21-python3-ubuntu \
    /opt/spark/bin/spark-submit --master "local[1]" --driver-memory 512m sql/bench/parity_spark_vs_sql.py
Hoặc trong spark_master (sau khi đã copy thư mục sql/): cd .../ETL/b_bronze && spark-submit --master "local[1]" sql/bench/parity_spark_vs_sql.py

Biến môi trường: CLICKHOUSE_HOST (clickhouse-server), CLICKHOUSE_PORT (8123), CLICKHOUSE_USER (clickhouse),
CLICKHOUSE_PASSWORD. Thoát với mã 1 nếu có ca lệch.
"""
import base64
import json
import os
import struct
import sys
import urllib.request

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))   # thư mục b_bronze

from pyspark.sql import SparkSession, functions as F                                        # noqa: E402
import preprocessing_func.product_snapshot_norm as P                                        # noqa: E402
import preprocessing_func.review_snapshot_norm as R                                         # noqa: E402

# (tên, biểu thức Spark giống job + ép kiểu đích, biểu thức SQL giống loader, kiểu so sánh, các chuỗi input)
# Kiểu so sánh: str | int | f32 (so sau khi làm tròn về float32) | ts (epoch giây)
LOWER_CASES = ["ĐẠI HỌC BÁCH KHOA", "Áo Thun ƯỚT", "İSTANBUL", "ΣΟΦΟΣ", "STRASSE ẞ", "ǅungla", "ＡＢＣ", "Ⅻ", "mixed Case 123"]
CASES = [
    ("normalize_price", lambda c: F.coalesce(P.normalize_price(c).cast("float"), F.lit(0.0).cast("float")),
     "ifNull(bronze_normalize_price(s), 0)", "f32",
     ["173.700₫", "1.299.000 ₫", "", "   ", "abc", "0", "0₫", "25.990.000đ", "123456789012345678",
      "1234567890123456789", "12a34", "VNĐ 99", "-5.000", "16.777.217", "99.999.999,99"]),
    ("normalize_discount", lambda c: P.normalize_discount(c).cast("float"),
     "bronze_normalize_discount(s)", "f32",
     ["-20%", "20 %", "15,5%", "+7%", "", " ", "abc", "-%", "20", "20%%", "1.2.3%", "- 20 %", "−20%",
      "20% ", "\t-30%\n", "100%", "-0%", "0,5%", "20\u000b%"]),
    ("normalize_sold", lambda c: P.normalize_sold(c).cast("int"),
     "bronze_normalize_sold(s)", "int",
     ["1.234", "Đã bán 56", "", "abc", "0", "Đã bán 5k+", "2147483647", " 12 ",
      "1k", "1.2k", "1,2k", "10k+", "2.3K", "1tr", "1,5 triệu", "3 nghìn", "1.0005k", "Đã bán 1k", "12k5"]),
    ("normalize_title", lambda c: F.coalesce(P.normalize_title(c, lower=True).cast("string"), F.lit("")),
     "ifNull(bronze_normalize_title(s), '')", "str",
     ["Áo Thun Nam 😀 Cotton!!", "  Bình   giữ nhiệt​ 500ml  ", "Sữa rửa mặt (Cetaphil) 125ml – chính hãng",
      "ÁO KHOÁC ĐẸP", "", "😀😀", "Nồi chiên 5.5L & 3.2L / 2 in 1 + 50%", "Tab\tand\u000bvt", "Việt Nam NFD",
      "ΣΟΦΙΑΣ", "İstanbul", "Straße", "日本製 タオル", "a b﻿c", "#1 Best-Seller™ ®", "line1\nline2", "  -  "]),
    ("normalize_brand", lambda c: P.normalize_brand(c),
     "bronze_normalize_brand(s)", "str",
     ["Elnera Chính Hãng", "Levi's", "H&M", "No Brand", "Bitis Hunter", "Biti's Hunter", "OEM", "", "  ",
      "Samsung Official Store", "Apple Flagship Store", "Xiaomi Official Stores", "Offical Shop", "chính hãng",
      "Thương hiệu Việt", "小米 Official", "Đồng Tâm", "Ñandú", "Việt", "officialstore", "BRAND​X",
      "Nike-Official", "Ⓐ Brand", "ÖKO-TEX"]),
    ("normalize_warranty", lambda c: P.normalize_warranty(c).cast("string"),
     "bronze_normalize_warranty(s)", "str",
     ["", " ", "-", "---", "0", "N/A", "n/a", "NA", "null", "None", "No", "Không", "KHÔNG CÓ", "Không bảo hành",
      "ko", "K", "12 tháng", "Bảo hành   điện tử 12 tháng", "Đổi trả trong 7 ngày", "không ", "không ",
      " Không ", "none!", "Không bảo hành.", "Không\tcó"]),
    ("normalize_rating", lambda c: P.normalize_rating(c).cast("float"),
     "bronze_normalize_rating(s)", "f32",
     ["4.8", "4,8", "4.8/5", "4.8 sao", "", "Chưa có đánh giá", "5", "5.1", "6", "0", " 4 . 5", "-1", "10/10", "4.85"]),
    ("normalize_rating_count", lambda c: P.normalize_rating_count(c).cast("int"),
     "bronze_normalize_rating_count(s)", "int",
     ["56 đánh giá", "1.234", "(9.9k+ đánh giá)", "(1,2k)", "5k+", "(5.6tr+ đánh giá)", "1,2 triệu", "",
      "Chưa có đánh giá", "(51 đánh giá)", "1.0005k", "2.5k", "0.0005k", "1K", "3 nghìn", "4ngàn", "1.5TR", "12k5"]),
    ("lower", lambda c: F.lower(c).cast("string"), "lowerUTF8(s)", "str", LOWER_CASES),
    ("trim", lambda c: F.trim(c), "trimBoth(s)", "str", ["  a b  ", "\ta\t", " a ", ""]),
    ("observed_at", lambda c: F.unix_timestamp(c.cast("timestamp")),
     "toUnixTimestamp(parseDateTimeBestEffortOrNull(s, 'UTC'))", "ts",
     ["2026-10-07T23:54:06.972076+07:00", "2026-10-07T23:54:06+07:00", "2026-10-07T16:54:06Z",
      "2026-10-07 23:54:06", "2026-10-07T23:54:06.1+00:00"]),
    ("joined_duration", lambda c: F.coalesce(R.to_hours(c).cast("float").cast("int"), F.lit(0)),
     "ifNull(bronze_double_to_int32(toFloat32(bronze_to_hours(s))), 0)", "int",
     ["Đã tham gia 7 năm", "Đã tham gia 6 tháng", "Đã tham gia 3 tuần", "3 ngày", "5 giờ", "30 phút", "90 phút",
      "", "hôm qua", "ĐÃ THAM GIA 2 NĂM", "1 năm 2 tháng"]),
    ("to_hours", lambda c: F.coalesce(R.to_hours(c).cast("float"), F.lit(0.0).cast("float")),
     "ifNull(toFloat32(bronze_to_hours(s)), 0)", "f32",
     ["Đánh giá vào 1 năm trước", "Đánh giá vào 2 tháng trước", "Đánh giá vào 1 tuần trước", "3 ngày trước",
      "5 giờ trước", "30 phút trước", "1 phút", "Đã dùng 1 tháng", "", "hôm qua", "  7 năm "]),
    ("parse_count", lambda c: R.parse_count(c).cast("int"),
     "bronze_parse_count(s)", "int",
     ["353 đánh giá", "1.234 đánh giá", "1.2k đánh giá", "1,2k lượt cảm ơn", "5k+", "1.2tr đánh giá", "2 triệu", "",
      "0 Lượt cảm ơn", "1 khách", "2 trăm", "1.5kg", "3 K", "3k5", "10 nghìn", "7 ngàn+", "triệu 5", "1.0005k",
      "12 TR", "8 Đánh giá", "1.2k\nlượt", "2tr.", "5 triệuđồng"]),
    ("parse_star_score", lambda c: R.parse_star_score(c).cast("float"),
     "toFloat32(bronze_parse_star_score(s))", "f32", ["5", "", "4 sao", "abc", " 3 ", "10"]),
    ("clean_comment", lambda c: R.clean_comment(c).cast("string"),
     "bronze_clean_comment(s)", "str",
     ["Êm chân! Bền!", "Hàng chính hãng, dùng rất thích ❤️", "dòng 1\\ndòng 2", "real\nnewline", "Tab\there", "",
      "   ", "ĐẸP QUÁ 😍😍", "NFD Việt", "a\u000bb", "giá 1.500.000đ - rẻ!!!", "İstanbul", "a\\tb\\rc"]),
    ("clean_prod_properties", lambda c: F.coalesce(R.clean_prod_properties(c).cast("string"), F.lit("")),
     "ifNull(bronze_clean_prod_properties(s), '')", "str",
     ['["màu: đen","size: size 37 =23.5cm"]', "[]", "", "not json", '["Màu: Đỏ đô"]',
      '["Size: Size 37", "size: size 37"]', '["no colon here"]', '[" Màu : Xanh "]', '["a:b:c"]',
      '[null, "màu: đen"]', "[null]", '[""]', "[1, 2]", '["màu: đen\\n"]', '["màu: đen\\nxanh"]', '["màu:"]',
      '["màu: màu"]', '["màu: màu xanh"]', '["SIZE: size  M"]', '["k: v\\r"]', '["Màu: ĐEN", "màu: đen"]', '{"a": 1}']),
]


def ch_query(sql: str):
    host = os.environ.get("CLICKHOUSE_HOST", "clickhouse-server")
    port = os.environ.get("CLICKHOUSE_PORT", "8123")
    user = os.environ.get("CLICKHOUSE_USER", "clickhouse")
    pwd = os.environ.get("CLICKHOUSE_PASSWORD", "")
    req = urllib.request.Request(f"http://{host}:{port}/?default_format=JSONEachRow", data=sql.encode("utf-8"))
    req.add_header("Authorization", "Basic " + base64.b64encode(f"{user}:{pwd}".encode()).decode())
    with urllib.request.urlopen(req, timeout=60) as resp:
        return [json.loads(line) for line in resp.read().decode("utf-8").splitlines() if line.strip()]


def norm(value, kind):
    if value is None:
        return None
    if kind == "f32":
        return struct.unpack("f", struct.pack("f", float(value)))[0]
    if kind in ("int", "ts"):
        return int(value)
    return value


def main():
    spark = SparkSession.builder.appName("bronze sql parity").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print(f"spark {spark.version}, ansi={spark.conf.get('spark.sql.ansi.enabled')}, "
          f"tz={spark.conf.get('spark.sql.session.timeZone')}")
    total, bad = 0, 0
    for name, spark_fn, sql_expr, kind, inputs in CASES:
        rows = [(i, s) for i, s in enumerate(inputs)]
        df = spark.createDataFrame(rows, "id int, s string")
        spark_out = {r["id"]: r["out"] for r in df.select("id", spark_fn(F.col("s")).alias("out")).collect()}
        payload = "\n".join(json.dumps({"id": i, "s": s}, ensure_ascii=False) for i, s in rows)
        sql = (f"SELECT id, {sql_expr} AS out FROM format(JSONEachRow, 'id UInt32, s String', $json${payload}$json$) "
               f"ORDER BY id SETTINGS output_format_json_quote_64bit_integers = 0")
        ch_out = {r["id"]: r["out"] for r in ch_query(sql)}
        for i, s in rows:
            a, b = norm(spark_out.get(i), kind), norm(ch_out.get(i), kind)
            total += 1
            ok = a == b
            bad += not ok
            print(f"{'OK  ' if ok else 'DIFF'} {name:<22} {json.dumps(s, ensure_ascii=False):<45} "
                  f"spark={json.dumps(a, ensure_ascii=False)}  sql={json.dumps(b, ensure_ascii=False)}")
    print(f"\n== {total - bad}/{total} ca khớp, {bad} ca lệch")
    spark.stop()
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
