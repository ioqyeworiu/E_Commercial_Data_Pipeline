"""
Sinh bộ dữ liệu benchmark (snapshot sản phẩm + review) đúng định dạng message của refresh_crawler / comment_crawler.

    python dataset/generate.py --scale 0.01 --out data_small        # thử nhanh ~100k message
    python dataset/generate.py --scale 1 --workers 4 --out data      # đầy đủ: đúng 10.000.000 message

Các bước (mỗi bước có marker, chạy lại sẽ bỏ qua bước đã xong — dữ liệu tất định theo --seed):
  1. catalog      -> <out>/tmp/catalog.pkl
  2. calibrate    -> <out>/tmp/calib.json  (m: hệ số khoảng cách crawl -> đúng số message ;
                                            lam: độ biến động -> ~50% cặp liền nhau giống hệt ;
                                            cap_med: số review / lần ghé -> ~600k review khác nhau)
  3. phase A      -> <out>/tmp/A_w<k>/  (mỗi worker: file theo ngày, chưa sắp xếp) + A_w<k>.done
  4. phase B      -> <out>/products/part-NNN.csv.gz (1 triệu dòng / file, sắp theo observed_at),
                     <out>/reviews/part-NNN.csv.gz, <out>/truth/*, <out>/manifest.json
"""
import argparse
import csv
import gzip
import hashlib
import io
import json
import multiprocessing as mp
import os
import pickle
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gen import catalog as C          # noqa: E402
from gen import dynamics as D         # noqa: E402
from gen import formats as F          # noqa: E402
from gen import names as N            # noqa: E402
from gen import text as T             # noqa: E402
from gen.common import DAYS, END_US, H, T0_US, h01, hour_profile, load_seed, rng_for   # noqa: E402

csv.field_size_limit(1 << 30)
HERE = os.path.dirname(os.path.abspath(__file__))
TARGET_TOTAL = 10_000_000
TARGET_DUP = 50_000
TARGET_REVIEWS = 600_000
TARGET_UNCHANGED = 0.50
CTX = {}


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


# ----------------------------------------------------------------------------- ngữ cảnh dùng chung (fork)
_CACHE = {}


def make_ctx(cat, seed, SEED, calib):
    P = cat["products"]
    sa = cat["seller_attrs"]
    if _CACHE.get("lam") != calib["lam"]:
        _CACHE["series"] = C.seller_series(sa, calib["lam"], SEED)
        _CACHE["lam"] = calib["lam"]
    scnt, sr10 = _CACHE["series"]
    if "users" not in _CACHE:
        n_users = max(2000, int(400_000 * len(P["url_id"]) / 150_000))
        _CACHE["users"] = N.make_users(seed["reviews"], n_users, rng_for(SEED, "users"))
        _CACHE["pools"] = T.comment_pools(seed["comments"])
    users, pools = _CACHE["users"], _CACHE["pools"]
    props_l1 = seed["reviews"]["prod_properties"]

    def props_cfg(i):
        r = rng_for(SEED, "props", int(P["url_id"][i]))
        cfg = props_l1.get(P["l1"][i]) or {}
        keys = list(cfg)
        if not keys or r.random() < 0.22:
            return lambda rr: []
        kw = np.array([sum(c for _, c in cfg[k]) for k in keys], float)
        nk = 1 if (len(keys) == 1 or r.random() < 0.7) else 2
        ks = [keys[j] for j in r.choice(len(keys), size=nk, replace=False, p=kw / kw.sum())]
        vals = {}
        for k in ks:
            vv = cfg[k]
            take = r.choice(len(vv), size=min(len(vv), int(r.integers(2, 7))), replace=False)
            vals[k] = [vv[t][0] for t in take]
        return lambda rr: [f"{k}: {vals[k][rr.integers(len(vals[k]))]}" for k in ks]

    return {"P": P, "sa": sa, "sellers": cat["sellers"], "leaves": cat["leaves"], "scnt": scnt, "sr10": sr10,
            "g": hour_profile(), "seed": SEED, "lam": calib["lam"], "m": calib["m"], "cap_med": calib["cap_med"],
            "p_dup": TARGET_DUP / (TARGET_TOTAL - TARGET_DUP), "users": users,
            "users_by_join": np.argsort(users["join_days"]),
            "comment": lambda l1, star, r: T.make_comment(pools, l1, star, r), "props_cfg": props_cfg}


def _dry(args):
    idx, = args
    st = {"pairs": 0, "same": 0, "msgs": 0, "reviews": 0, "review_msgs": 0}
    for i in idx:
        D.simulate(CTX, int(i), None, None, st)
    return st


def dry_run(ctx, idx, workers):
    global CTX
    CTX = ctx
    chunks = [idx[k::workers] for k in range(workers)]
    if workers == 1:
        parts = [_dry((chunks[0],))]
    else:
        with mp.get_context("fork").Pool(workers) as pool:
            parts = pool.map(_dry, [(c,) for c in chunks])
    tot = {k: sum(p[k] for p in parts) for k in parts[0]}
    tot["unchanged"] = tot["same"] / max(tot["pairs"], 1)
    return tot


def calibrate(cat, seed, SEED, scale, workers, path):
    if os.path.exists(path):
        return json.load(open(path))
    P = cat["products"]
    n = len(P["url_id"])
    rs = np.random.default_rng(SEED)
    sample = np.sort(rs.choice(n, size=min(n, 8000), replace=False))
    f = n / len(sample)
    tgt_msgs = (TARGET_TOTAL - TARGET_DUP) * scale * 1.0015
    tgt_rev = TARGET_REVIEWS * scale
    calib = {"m": 1.0, "lam": 1.0, "cap_med": 20.0}
    lo_l, hi_l = 0.02, 50.0
    for it in range(9):
        for _ in range(3):
            st = dry_run(make_ctx(cat, seed, SEED, calib), sample, workers)
            calib["m"] *= (st["msgs"] * f) / tgt_msgs
        st = dry_run(make_ctx(cat, seed, SEED, calib), sample, workers)
        log(f"calib it{it}: lam={calib['lam']:.4f} m={calib['m']:.4f} msgs~{st['msgs'] * f:,.0f} "
            f"unchanged={st['unchanged']:.4f} reviews~{st['reviews'] * f:,.0f}")
        if abs(st["unchanged"] - TARGET_UNCHANGED) < 0.006:      # mẫu chỉ cần gần đúng, vòng toàn catalog tinh chỉnh
            break
        if st["unchanged"] > TARGET_UNCHANGED:
            lo_l = calib["lam"]
        else:
            hi_l = calib["lam"]
        calib["lam"] = float(np.sqrt(lo_l * hi_l))
    for _ in range(3):
        st = dry_run(make_ctx(cat, seed, SEED, calib), sample, workers)
        calib["cap_med"] = float(np.clip(calib["cap_med"] * tgt_rev / max(st["reviews"] * f, 1) , 1, 5000))
    # tinh chỉnh trên TOÀN BỘ catalog (tất định -> phase A ra đúng các số này):
    #   không đổi 50% ± 0,3% ; message duy nhất đủ để cắt đúng 10M×scale (dư <= 0,4%) ; review ±3%
    allidx = np.arange(n)
    need = (TARGET_TOTAL - TARGET_DUP) * scale * 1.0003
    prev = None
    for it in range(9):
        st = dry_run(make_ctx(cat, seed, SEED, calib), allidx, workers)
        log(f"full dry run {it}: lam={calib['lam']:.4f} m={calib['m']:.4f} cap={calib['cap_med']:.1f} -> "
            f"msgs={st['msgs']:,} unchanged={st['unchanged']:.4f} reviews={st['reviews']:,}")
        ok_u = abs(st["unchanged"] - TARGET_UNCHANGED) <= 0.003
        ok_m = need <= st["msgs"] <= tgt_msgs * 1.004
        ok_r = abs(st["reviews"] / tgt_rev - 1) <= 0.03
        if ok_m and (ok_u and ok_r or it >= 6):
            break
        if not ok_u and it < 6:
            slope = -0.14                                   # d(không đổi)/d(ln lam), đo ở bản 10%
            if prev and abs(np.log(calib["lam"] / prev[0])) > 1e-6:
                slope = float(np.clip((st["unchanged"] - prev[1]) / np.log(calib["lam"] / prev[0]), -0.5, -0.03))
            prev = (calib["lam"], st["unchanged"])
            calib["lam"] *= float(np.exp((TARGET_UNCHANGED - st["unchanged"]) / slope))
        if not ok_r and it < 6:
            calib["cap_med"] = float(np.clip(calib["cap_med"] * tgt_rev / max(st["reviews"], 1), 1, 5000))
        calib["m"] *= st["msgs"] / tgt_msgs
    if st["msgs"] < need:
        raise SystemExit(f"hiệu chỉnh không đủ message ({st['msgs']:,} < {need:,.0f}) — xóa tmp/calib.json rồi chạy lại")
    calib.update({"dry_msgs": st["msgs"], "dry_unchanged": st["unchanged"], "dry_reviews": st["reviews"]})
    json.dump(calib, open(path, "w"), indent=1)
    return calib


# ----------------------------------------------------------------------------- phase A
def _phase_a(args):
    w, W, out = args
    d = os.path.join(out, "tmp", f"A_w{w}")
    os.makedirs(d, exist_ok=True)
    fh, wr = {}, {}

    def writer(day):
        if day not in wr:
            fh[day] = gzip.open(os.path.join(d, f"p_{day:03d}.csv.gz"), "wt", encoding="utf-8", newline="",
                                compresslevel=1)
            wr[day] = csv.writer(fh[day], lineterminator="\n")
        return wr[day]

    rf = gzip.open(os.path.join(d, "reviews.csv.gz"), "wt", encoding="utf-8", newline="", compresslevel=1)
    rw = csv.writer(rf, lineterminator="\n")
    tf = gzip.open(os.path.join(d, "truth_products.csv.gz"), "wt", encoding="utf-8", newline="")
    tw = csv.writer(tf, lineterminator="\n")
    P = CTX["P"]
    sellers = CTX["sellers"]

    def emit_product(ts, url, msg, dup):
        day = int((ts - T0_US) // 86_400_000_000)
        writer(day).writerow([ts, url] + [F.cell(v) for v in msg] + [F.iso(ts), url, dup])

    ridx = [0]

    def emit_review(ts, url, rec):
        row = [ts] + [F.cell(v) for v in rec] + [url, 0]
        rw.writerow(row)
        ridx[0] += 1
        if h01("rdup", url, ts, ridx[0]) < 0.005:                  # Kafka gửi lặp review
            rw.writerow(row[:-1] + [1])

    for i in range(w, len(P["url_id"]), W):
        res = D.simulate(CTX, i, emit_product, emit_review)
        si = int(P["seller"][i])
        s = sellers[si]
        canon_s = sellers[s["twin_of"]]["name"] if "twin_of" in s else s["name"]
        tw.writerow([int(P["url_id"][i]), CTX["leaves"][int(P["leaf"][i])]["path"], P["l1"][i], P["brand"][i],
                     P["brand_display"][i], canon_s, s["name"], int(CTX["sa"]["official"][si]),
                     round(float(P["z"][i]), 4), round(float(P["u"][i]), 4), round(float(P["rate_day"][i]), 6),
                     round(float(P["rating_p"][i]), 4), int(P["S0"][i]), int(P["R0"][i]),
                     int(P["fake"][i]), int(P["rising"][i]), int(P["launch_h"][i]), int(P["delist_h"][i]),
                     int(P["list_price"][i]), float(P["base_disc"][i]),
                     "".join(str(int(x)) for x in P["sale_part"][i]),
                     res["n_crawls"] if res else 0, res["sold_end"] if res else int(P["S0"][i]),
                     res["R_end"] if res else int(P["R0"][i]), res["n_rev"] if res else 0])
    for f_ in fh.values():
        f_.close()
    rf.close()
    tf.close()
    open(os.path.join(out, "tmp", f"A_w{w}.done"), "w").write("ok")
    return w


TRUTH_P_COLS = ["url_id", "category_path", "l1", "brand_canonical", "brand_display", "seller_canonical",
                "seller_display", "seller_is_official", "popularity_z", "popularity_pct", "sales_rate_per_day",
                "rating_prob", "sold_at_t0", "rating_cnt_at_t0", "fake_discount", "rising", "launch_hour",
                "delist_hour", "list_price", "base_discount_pct", "sale_participation_9.9_10.10_11.11_BF",
                "n_crawls", "sold_end", "rating_cnt_end", "reviews_emitted"]


# ----------------------------------------------------------------------------- phase B
def _sort_key(line):
    ts, url, _ = line.split(",", 2)
    return int(ts), int(url), line.endswith(",1")


def phase_b(out, W, scale, calib):
    os.makedirs(os.path.join(out, "products"), exist_ok=True)
    os.makedirs(os.path.join(out, "reviews"), exist_ok=True)
    os.makedirs(os.path.join(out, "truth"), exist_ok=True)
    total_target = int(round(TARGET_TOTAL * scale))
    per_part = 1_000_000 if scale >= 0.5 else max(10_000, total_target // 5)
    header = F.PRODUCT_FIELDS + F.EXTRA_FIELDS
    part, rows_in_part, written, uniq, dup = 0, 0, 0, 0, 0
    per_day = []
    last_ts = None
    f = None
    md5 = {}

    def open_part(k):
        fn = os.path.join(out, "products", f"part-{k:03d}.csv.gz")
        fp = gzip.open(fn, "wt", encoding="utf-8", newline="")
        fp.write(",".join(header) + "\n")
        return fp

    f = open_part(0)
    done = False
    for day in range(DAYS):
        lines = []
        for w in range(W):
            fn = os.path.join(out, "tmp", f"A_w{w}", f"p_{day:03d}.csv.gz")
            if os.path.exists(fn):
                with gzip.open(fn, "rt", encoding="utf-8", newline="") as g:
                    lines.extend(g.read().splitlines())
        lines.sort(key=_sort_key)
        n_day = 0
        for ln in lines:
            if written >= total_target:
                done = True
                break
            is_dup = ln.endswith(",1")
            if is_dup and written + 1 > total_target:
                continue
            ts, rest = ln.split(",", 1)                      # chỉ bỏ cột khóa sắp xếp ts
            f.write(rest + "\n")
            written += 1
            rows_in_part += 1
            n_day += 1
            dup += is_dup
            uniq += not is_dup
            last_ts = int(ts)
            if rows_in_part >= per_part and written < total_target:
                f.close()
                part += 1
                rows_in_part = 0
                f = open_part(part)
        per_day.append(n_day)
        log(f"phase B day {day:02d}: {n_day:,} msg, tổng {written:,}")
        if done:
            break
    f.close()
    # review: chỉ giữ review có observed_at <= message sản phẩm cuối cùng được giữ
    rows = []
    for w in range(W):
        with gzip.open(os.path.join(out, "tmp", f"A_w{w}", "reviews.csv.gz"), "rt", encoding="utf-8",
                       newline="") as g:
            for ln in g.read().splitlines():
                if int(ln.split(",", 1)[0]) <= last_ts:
                    rows.append(ln)
    rows.sort(key=_sort_key)
    r_header = F.REVIEW_FIELDS + F.EXTRA_FIELDS
    r_per = 500_000 if scale >= 0.5 else max(10_000, len(rows) // 2 + 1)
    r_dup = sum(1 for ln in rows if ln.endswith(",1"))
    for k in range(0, max(len(rows), 1), r_per):
        with gzip.open(os.path.join(out, "reviews", f"part-{k // r_per:03d}.csv.gz"), "wt", encoding="utf-8",
                       newline="") as g:
            g.write(",".join(r_header) + "\n")
            for ln in rows[k:k + r_per]:
                g.write(ln.split(",", 1)[1] + "\n")
    # truth
    with gzip.open(os.path.join(out, "truth", "products.csv.gz"), "wt", encoding="utf-8", newline="") as g:
        g.write(",".join(TRUTH_P_COLS) + "\n")
        for w in range(W):
            with gzip.open(os.path.join(out, "tmp", f"A_w{w}", "truth_products.csv.gz"), "rt",
                           encoding="utf-8", newline="") as t:
                g.write(t.read())
    for sub in ("products", "reviews"):
        for fn in sorted(os.listdir(os.path.join(out, sub))):
            h = hashlib.md5()
            with open(os.path.join(out, sub, fn), "rb") as fp:
                for blk in iter(lambda: fp.read(1 << 20), b""):
                    h.update(blk)
            md5[f"{sub}/{fn}"] = h.hexdigest()
    return {"product_messages": written, "product_unique": uniq, "product_dup": dup,
            "last_observed_at": F.iso(last_ts), "per_day": per_day, "review_messages": len(rows),
            "review_dup": r_dup, "md5": md5, "parts_products": part + 1}


def write_truth_static(cat, out):
    with gzip.open(os.path.join(out, "truth", "sellers.csv.gz"), "wt", encoding="utf-8", newline="") as g:
        w = csv.writer(g, lineterminator="\n")
        w.writerow(["seller_idx", "name", "canonical", "real_seed", "is_official", "risky", "fake_prone",
                    "rating_cnt_t0", "rating_t0", "weight"])
        sa = cat["seller_attrs"]
        for i, s in enumerate(cat["sellers"]):
            canon = cat["sellers"][s["twin_of"]]["name"] if "twin_of" in s else s["name"]
            w.writerow([i, s["name"], canon, int(s.get("real", False)), int(sa["official"][i]), int(sa["risky"][i]),
                        int(sa["fake_p"][i] > 0.1), int(sa["cnt0"][i]), round(float(sa["rate0"][i]), 2),
                        f"{s['w']:.3e}"])
    P = cat["products"]
    pairs = sorted({(d, c) for d, c in zip(P["brand_display"], P["brand"]) if d != c})
    with gzip.open(os.path.join(out, "truth", "brand_variants.csv.gz"), "wt", encoding="utf-8", newline="") as g:
        w = csv.writer(g, lineterminator="\n")
        w.writerow(["brand_display", "brand_canonical"])
        w.writerows(pairs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--seed", type=int, default=20261128)
    ap.add_argument("--out", default=os.path.join(HERE, "..", "data"))
    ap.add_argument("--seed-dir", default=os.path.join(HERE, "seed"))
    ap.add_argument("--redo-b", action="store_true", help="xóa kết quả phase B rồi trộn lại từ tmp/")
    a = ap.parse_args()
    out = os.path.abspath(a.out)
    if a.redo_b:
        import shutil
        for sub in ("products", "reviews", "truth"):
            shutil.rmtree(os.path.join(out, sub), ignore_errors=True)
        if os.path.exists(os.path.join(out, "manifest.json")):
            os.remove(os.path.join(out, "manifest.json"))
    os.makedirs(os.path.join(out, "tmp"), exist_ok=True)
    t0 = time.time()
    seed = load_seed(a.seed_dir)
    cpath = os.path.join(out, "tmp", "catalog.pkl")
    if os.path.exists(cpath):
        cat = pickle.load(open(cpath, "rb"))
    else:
        log("catalog ...")
        cat = C.build(seed, a.scale, a.seed)
        pickle.dump(cat, open(cpath, "wb"))
    log(f"catalog: {len(cat['products']['url_id']):,} sản phẩm, {len(cat['sellers']):,} seller, "
        f"{len(cat['leaves'])} lá ({time.time() - t0:.0f}s)")
    calib = calibrate(cat, seed, a.seed, a.scale, a.workers, os.path.join(out, "tmp", "calib.json"))
    log(f"calib: {calib}")
    global CTX
    CTX = make_ctx(cat, seed, a.seed, calib)
    todo = [w for w in range(a.workers) if not os.path.exists(os.path.join(out, "tmp", f"A_w{w}.done"))]
    if todo:
        log(f"phase A: worker {todo}")
        with mp.get_context("fork").Pool(len(todo)) as pool:
            for w in pool.imap_unordered(_phase_a, [(w, a.workers, out) for w in todo]):
                log(f"phase A worker {w} xong")
    if not os.path.exists(os.path.join(out, "manifest.json")):
        res = phase_b(out, a.workers, a.scale, calib)
        write_truth_static(cat, out)
        manifest = {"seed": a.seed, "scale": a.scale, "workers": a.workers, "window": ["2026-09-01", "2026-11-27"],
                    "products": len(cat["products"]["url_id"]), "sellers": len(cat["sellers"]),
                    "leaves": len(cat["leaves"]), "official_store_synthetic": cat["official_store_n"],
                    "seller_tail_share": cat["tau"], "calib": calib, **res,
                    "elapsed_s": round(time.time() - t0)}
        json.dump(manifest, open(os.path.join(out, "manifest.json"), "w"), indent=1, ensure_ascii=False)
    log(f"xong ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
