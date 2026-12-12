-- =============================================================================
-- compare.sql - ft.sh ch-compare: số dòng + checksum dữ liệu thử trên replica đang kết nối.
-- Tham số {run:String} = mã lượt thử (results/.current). TSV, thứ tự cột khớp lib/report.sh:
--   replica probe_rows probe_uniq probe_hash sink_rows sink_uniq sink_hash
-- *_hash = tổng cityHash64 của khóa (không phụ thuộc thứ tự): 3 replica bằng nhau => cùng dữ liệu.
-- =============================================================================
SELECT
    hostName(),
    (SELECT count()                   FROM ft_test.probe WHERE run = {run:String}),
    (SELECT uniqExact(seq)            FROM ft_test.probe WHERE run = {run:String}),
    (SELECT sum(cityHash64(run, seq)) FROM ft_test.probe WHERE run = {run:String}),
    (SELECT count()                                        FROM ft_test.spark_sink),
    (SELECT uniqExact(kafka_partition, kafka_offset)       FROM ft_test.spark_sink),
    (SELECT sum(cityHash64(kafka_partition, kafka_offset)) FROM ft_test.spark_sink)
FORMAT TSV;
