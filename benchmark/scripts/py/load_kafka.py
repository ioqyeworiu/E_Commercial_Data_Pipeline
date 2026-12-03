"""
Nạp bộ dữ liệu benchmark vào Kafka MỘT LẦN, đúng cấu hình producer của refresh_crawler / comment_crawler,
rồi tính offset cắt cho từng mức (1M/3M/5M/7M/10M) từ delivery report.

    python scripts/py/load_kafka.py --data data --out data/kafka_levels.json

- key = url_id (bytes) ; value = JSON như crawler: sản phẩm json.dumps(record) (ASCII escape như refresh_crawler),
  review json.dumps(record, ensure_ascii=False) (như comment_crawler).
- timestamp Kafka = observed_at (crawler để CreateTime = lúc gửi ; ở đây gán observed_at để kiểm chéo bằng offsets_for_times
  và để các mức cắt theo thời gian đúng nghĩa). Pipeline không dùng timestamp Kafka (dùng observed_at trong payload).
- Mức N = N message sản phẩm đầu tiên theo observed_at (thứ tự CSV) ; review: mọi message có observed_at <= message thứ N.
  Producer idempotent giữ thứ tự trong từng partition -> offset kết thúc của mức trên partition p = (offset lớn nhất của các
  message < N thuộc p) + 1.
- Ghi throughput nạp (msg/s, MB/s mỗi 5 giây) -> <out_dir>/load_kafka_progress.csv : số đo tầng "nguồn".
"""
import argparse
import csv
import glob
import gzip
import json
import os
import sys
import time
from datetime import datetime

import numpy as np
from confluent_kafka import Consumer, Producer, TopicPartition

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "dataset"))
from gen.formats import csv_to_product, csv_to_review   # noqa: E402

csv.field_size_limit(1 << 30)
# 100k: mức thử nhanh cho P6/P7 (chạy thử pipeline vài phút) ; 1M..10M là các mức đo thật (bench.env LEVELS)
LEVELS = [100_000, 1_000_000, 3_000_000, 5_000_000, 7_000_000, 10_000_000]


def level_name(n):
    return f"{n // 1_000_000}M" if n >= 1_000_000 else f"{n // 1000}k"


def producer(bootstrap):
    # giống create_producer() của crawler + vài tham số nạp lô (không đổi ngữ nghĩa giao nhận)
    return Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True, "linger.ms": 10,
                     "compression.type": "snappy", "queue.buffering.max.messages": 200_000,
                     "queue.buffering.max.kbytes": 262_144})


def count_rows(files):
    n = 0
    for fn in files:
        with gzip.open(fn, "rt", encoding="utf-8", newline="") as f:
            n += sum(1 for _ in f) - 1
    return n


def load_topic(p, topic, files, to_record, ensure_ascii, total, prog_path, label):
    part = np.full(total, -1, np.int8)
    off = np.full(total, -1, np.int64)
    ts_ms = np.zeros(total, np.int64)
    errors = [0]
    sent_bytes = [0]

    def make_cb(i):
        def cb(err, msg):
            if err is not None:
                errors[0] += 1
            else:
                part[i] = msg.partition()
                off[i] = msg.offset()
        return cb

    t0 = time.time()
    last_t, last_i, last_b = t0, 0, 0
    with open(prog_path, "a", newline="") as pf:
        pw = csv.writer(pf)
        if pf.tell() == 0:
            pw.writerow(["topic", "elapsed_s", "produced", "delivered", "msg_per_s", "mb_per_s"])
        i = 0
        for fn in files:
            with gzip.open(fn, "rt", encoding="utf-8", newline="") as f:
                for row in csv.DictReader(f):
                    rec = to_record(row)
                    val = json.dumps(rec, ensure_ascii=ensure_ascii).encode("utf-8")
                    ts = int(datetime.fromisoformat(row["observed_at"]).timestamp() * 1000)
                    ts_ms[i] = ts
                    while True:
                        try:
                            p.produce(topic, key=row["_kafka_key"].encode("utf-8"), value=val, timestamp=ts,
                                      on_delivery=make_cb(i))
                            break
                        except BufferError:
                            p.poll(0.2)
                    sent_bytes[0] += len(val)
                    i += 1
                    if i % 2000 == 0:
                        p.poll(0)
                    now = time.time()
                    if now - last_t >= 5:
                        dl = int((off[:i] >= 0).sum())
                        pw.writerow([topic, round(now - t0, 1), i, dl, round((i - last_i) / (now - last_t)),
                                     round((sent_bytes[0] - last_b) / (now - last_t) / 1e6, 2)])
                        pf.flush()
                        print(f"{label}: {i:,}/{total:,} ({(i - last_i) / (now - last_t):,.0f} msg/s)", flush=True)
                        last_t, last_i, last_b = now, i, sent_bytes[0]
        left = p.flush(600)
        el = time.time() - t0
        pw.writerow([topic, round(el, 1), i, int((off >= 0).sum()), round(i / el), round(sent_bytes[0] / el / 1e6, 2)])
    if left or errors[0] or (off < 0).any():
        raise SystemExit(f"{topic}: {errors[0]} lỗi giao nhận, {int((off < 0).sum())} message chưa có offset")
    return part, off, ts_ms, {"messages": i, "seconds": round(el, 1), "msg_per_s": round(i / el),
                              "mb_per_s": round(sent_bytes[0] / el / 1e6, 2), "bytes": sent_bytes[0]}


def ends_for(part, off, n, n_part):
    out = {}
    for p in range(n_part):
        m = part[:n] == p
        out[str(p)] = int(off[:n][m].max()) + 1 if m.any() else 0
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default=None)
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:9092"))
    ap.add_argument("--product-topic", default="bench_product_data_changes")
    ap.add_argument("--review-topic", default="bench_user_review")
    ap.add_argument("--partitions", type=int, default=3)
    a = ap.parse_args()
    out = a.out or os.path.join(a.data, "kafka_levels.json")
    prog = os.path.join(os.path.dirname(out), "load_kafka_progress.csv")
    man = json.load(open(os.path.join(a.data, "manifest.json"), encoding="utf-8"))
    pfiles = sorted(glob.glob(os.path.join(a.data, "products", "part-*.csv.gz")))
    rfiles = sorted(glob.glob(os.path.join(a.data, "reviews", "part-*.csv.gz")))
    n_p, n_r = man["product_messages"], man["review_messages"]
    p = producer(a.bootstrap)
    pp, po, pts, pstat = load_topic(p, a.product_topic, pfiles, csv_to_product, True, n_p, prog, "sản phẩm")
    rp, ro, rts, rstat = load_topic(p, a.review_topic, rfiles, csv_to_review, False, n_r, prog, "review")
    scale = man["scale"]
    levels = {}
    for L in LEVELS:
        n = int(round(L * scale))
        if n > n_p:
            continue
        cut = int(pts[n - 1])
        nr = int(np.searchsorted(rts, cut, side="right"))
        name = level_name(L)
        levels[name] = {"product_messages": n, "cut_observed_at_ms": cut,
                        "cut_observed_at": datetime.fromtimestamp(cut / 1000).astimezone().isoformat(),
                        "review_messages": nr,
                        "product_end_offsets": ends_for(pp, po, n, a.partitions),
                        "review_end_offsets": ends_for(rp, ro, nr, a.partitions)}
    # kiểm chéo: offsets_for_times(cut + 1ms) phải >= offset cắt (cùng ms có thể nhiều message -> so <=)
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "bench_levels_check", "enable.auto.commit": False})
    checks = {}
    for name, lv in levels.items():
        tps = [TopicPartition(a.product_topic, int(k), lv["cut_observed_at_ms"] + 1) for k in lv["product_end_offsets"]]
        got = c.offsets_for_times(tps, timeout=30)
        checks[name] = all(t.offset == -1 or t.offset >= lv["product_end_offsets"][str(t.partition)] for t in got)
    c.close()
    res = {"bootstrap": a.bootstrap, "product_topic": a.product_topic, "review_topic": a.review_topic,
           "partitions": a.partitions, "data_md5": man.get("md5"), "load": {"products": pstat, "reviews": rstat},
           "product_partition_counts": {str(k): int((pp == k).sum()) for k in range(a.partitions)},
           "levels": levels, "offsets_for_times_check": checks}
    json.dump(res, open(out, "w", encoding="utf-8"), indent=1, ensure_ascii=False)
    print(json.dumps({k: res[k] for k in ("load", "product_partition_counts", "offsets_for_times_check")}, indent=1))


if __name__ == "__main__":
    main()
