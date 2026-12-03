"""
Kiểm chứng bộ dữ liệu sinh ra (đọc lần lượt từng part, không nạp hết vào RAM):
  1. bất biến cứng (phải 0 lỗi)          2. so với seed thật          3. đặc tính dashboard cần
-> <data>/validation.json, benchmark/dataset/VALIDATION.md, benchmark/dataset/figures/*.png

    python dataset/validate.py --data data            (trong container bench)
"""
import argparse
import bisect
import csv
import glob
import gzip
import hashlib
import json
import os
import re
import sys
from array import array
from collections import Counter, defaultdict
from datetime import datetime, timedelta

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "scripts", "py"))
from gen.common import DAYS, OUTAGE_H, SALE_DAYS, T0, load_seed   # noqa: E402
import vizstyle as V                                    # noqa: E402

csv.field_size_limit(1 << 30)
FIELDS = ["title", "brand", "price", "discount", "sellPrice", "sold", "productRate", "productRateCount",
          "categoryTree", "brandOrigin", "madeIn", "warranty", "description", "seller", "sellerRate",
          "sellerRateCount", "additionalInfo"]
T0S = T0.timestamp()
REF_DAY = 78     # 2026-11-18: ngày thường (sau đợt tăng giá sau 11.11, trước khi hàng 'giảm giá ảo' nâng giá cho Black Friday)


def cnt(v):
    """'56' -> (56, 56) ; '3k' -> (3000, 3999) ; '' -> (0, 0)"""
    if not v:
        return 0, 0
    m = re.match(r"^(\d+)k$", v)
    if m:
        n = int(m.group(1)) * 1000
        return n, n + 999
    return int(v), int(v)


def money(v):
    d = re.sub(r"[^0-9]", "", v or "")
    return float(d) if d else 0.0


def ts_of(iso):
    return datetime.fromisoformat(iso).timestamp()


def q(vals, ps=(0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)):
    v = np.sort(np.asarray(vals, float))
    return {str(p): (float(v[int(p * (len(v) - 1))]) if len(v) else None) for p in ps}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=os.path.join(HERE, "..", "data"))
    ap.add_argument("--seed-dir", default=os.path.join(HERE, "seed"))
    ap.add_argument("--figures", default=os.path.join(HERE, "figures"))
    ap.add_argument("--report", default=os.path.join(HERE, "VALIDATION.md"))
    a = ap.parse_args()
    seed = load_seed(a.seed_dir)
    os.makedirs(a.figures, exist_ok=True)
    man = json.load(open(os.path.join(a.data, "manifest.json"), encoding="utf-8"))
    n_prod = man["products"]
    base_url = 3_000_001
    inv = Counter()
    ex = {}

    def bad(k, sample):
        inv[k] += 1
        ex.setdefault(k, sample)

    # ------------------------------------------------------------------ sản phẩm
    total = uniq = dup = 0
    prev_obs = ""
    last = {}                      # url -> (ts, msg tuple, sold_lo, rc)
    first_ts = {}
    crawl_ts = defaultdict(lambda: array("i"))
    crawl_rc = defaultdict(lambda: array("i"))
    pairs = same = 0
    fchg = Counter()
    per_day = np.zeros(DAYS, int)
    prod_day = np.zeros(DAYS, int)
    last_day = {}
    revenue_day = np.zeros(DAYS)
    units_day = np.zeros(DAYS)
    units_exact_day = np.zeros(DAYS)      # chỉ sản phẩm 'đã bán' < 1000 (hiển thị chính xác, không nhảy bậc 1k)
    ref = {}
    seller_rev = Counter()
    seller_listings = Counter()
    latest = {}
    cats = Counter()
    sell_day = np.full((n_prod, DAYS), np.nan, np.float32)
    list_day = np.full((n_prod, DAYS), np.nan, np.float32)
    disc_day = np.full((n_prod, DAYS), np.nan, np.float32)
    prev_line = None
    for fn in sorted(glob.glob(os.path.join(a.data, "products", "part-*.csv.gz"))):
        with gzip.open(fn, "rt", encoding="utf-8", newline="") as f:
            rd = csv.reader(f)
            header = next(rd)
            for row in rd:
                total += 1
                r = dict(zip(header, row))
                url = int(r["urlId"])
                obs = r["observed_at"]
                if obs < prev_obs:
                    bad("not_sorted", obs)
                prev_obs = obs
                if r["_dup"] == "1":
                    dup += 1
                    if prev_line is None or prev_line[:-1] != row[:-1]:
                        bad("dup_not_identical", url)
                    prev_line = row
                    continue
                prev_line = row
                uniq += 1
                ts = ts_of(obs)
                day = int((ts - T0S) // 86400)
                msg = tuple(r[k] for k in FIELDS)
                slo, shi = cnt(r["sold"])
                rc = int(r["productRateCount"] or 0)
                if rc > shi:
                    bad("rate_cnt_gt_sold", f"{url}: {rc} > sold '{r['sold']}'")
                if url in last:
                    lts, lmsg, lslo, lrc = last[url]
                    if ts <= lts:
                        bad("dup_url_observed_at", f"{url} @ {obs}")
                    if slo < lslo:
                        bad("sold_decreased", f"{url}: {lslo} -> {slo} @ {obs}")
                    if rc < lrc:
                        bad("rate_cnt_decreased", f"{url}: {lrc} -> {rc} @ {obs}")
                    pairs += 1
                    same += lmsg == msg
                    for i, k in enumerate(FIELDS):
                        if lmsg[i] != msg[i]:
                            fchg[k] += 1
                    sp = money(r["sellPrice"])
                    if slo > lslo and 0 <= day < DAYS:
                        units_day[day] += slo - lslo
                        if slo < 1000:
                            units_exact_day[day] += slo - lslo
                    if slo > lslo and 0 <= day < DAYS and sp > 0:
                        rev = (slo - lslo) * sp
                        revenue_day[day] += rev
                        if r["seller"]:
                            seller_rev[r["seller"]] += rev
                else:
                    first_ts[url] = ts
                last[url] = (ts, msg, slo, rc)
                crawl_ts[url].append(int(ts - T0S))
                crawl_rc[url].append(rc)
                if 0 <= day < DAYS:
                    per_day[day] += 1
                    if last_day.get(url) != day:
                        prod_day[day] += 1
                        last_day[url] = day
                    sp = money(r["sellPrice"])
                    if sp > 0:
                        idx = url - base_url
                        sell_day[idx, day] = sp
                        list_day[idx, day] = money(r["price"]) or sp
                        disc_day[idx, day] = float(r["discount"].strip("-%") or 0)
                st = latest.setdefault(url, {})
                if r["categoryTree"]:
                    st["cat"] = r["categoryTree"]
                if r["seller"]:
                    st["seller"] = r["seller"]
                if money(r["sellPrice"]) > 0:
                    st["sp"] = money(r["sellPrice"])
                    st["disc"] = float(r["discount"].strip("-%") or 0)
                st.update(sold=slo, rc=rc, rate=float(r["productRate"]) if r["productRate"] else None,
                          brand=r["brand"], origin=r["brandOrigin"], warranty=r["warranty"])
                if day <= REF_DAY:
                    ref[url] = dict(st)
    for url, st in latest.items():
        cats[st.get("cat", "")] += 1
    for url, st in ref.items():
        seller_listings[st.get("seller", "")] += 1
    if total != man["product_messages"]:
        bad("count_mismatch_manifest", f"{total} != {man['product_messages']}")

    # ------------------------------------------------------------------ review
    rv_total = rv_dup = 0
    keys = set()
    visits = Counter()
    stars = Counter()
    empty_by_star, total_by_star = Counter(), Counter()
    img = props_n = None
    img_c, props_c, rate_shape, use_shape, styles = Counter(), Counter(), Counter(), Counter(), Counter()
    rv_per_product = Counter()
    users = Counter()
    misaligned = 0
    unit_days = {"phút": 1 / 1440, "giờ": 1 / 24, "ngày": 1, "tháng": 30, "năm": 365}
    for fn in sorted(glob.glob(os.path.join(a.data, "reviews", "part-*.csv.gz"))):
        with gzip.open(fn, "rt", encoding="utf-8", newline="") as f:
            rd = csv.reader(f)
            header = next(rd)
            for row in rd:
                r = dict(zip(header, row))
                rv_total += 1
                if r["_dup"] == "1":
                    rv_dup += 1
                    continue
                url = int(r["url_id"])
                ts = ts_of(r["observed_at"])
                if url not in first_ts:
                    bad("review_orphan_product", url)
                elif ts <= first_ts[url]:
                    bad("review_before_first_snapshot", f"{url} @ {r['observed_at']}")
                k = hashlib.sha256("\x01".join([r["url_id"], r["user_name"], r["comment"], r["star_score"],
                                                r["prod_properties"]]).encode()).hexdigest()
                if k not in keys:
                    keys.add(k)
                    rv_per_product[url] += 1
                    st = int(r["star_score"] or 0)
                    stars[st] += 1
                    total_by_star[st] += 1
                    empty_by_star[st] += r["comment"] == ""
                    img_c[min(len(json.loads(r["images_urls"] or "[]")), 5)] += 1
                    props_c[len(json.loads(r["prod_properties"] or "[]"))] += 1
                    users[r["user_name"]] += 1
                visits[(url, r["observed_at"])] += 1
                rt = r["rate_time"]
                rate_shape[re.sub(r"\d+", "N", rt)[:30]] += 1
                use_shape[re.sub(r"\d+", "N", r["use_time"])[:30]] += 1
                if not rt.startswith("Đánh giá vào"):
                    misaligned += 1
                m1 = re.match(r"Đã tham gia (\d+) (ngày|tháng|năm)", r["joined_duration"])
                m2 = re.match(r"Đánh giá vào (\d+) (phút|giờ|ngày|tháng|năm)", rt if rt.startswith("Đánh") else r["use_time"])
                if m1 and m2:
                    j_hi = (int(m1.group(1)) + 1) * unit_days[m1.group(2)]
                    a_lo = int(m2.group(1)) * unit_days[m2.group(2)]
                    if a_lo > j_hi:
                        bad("review_older_than_account", f"{r['joined_duration']} / {rt}")
    for (url, obs), n in visits.items():
        ts = int(ts_of(obs) - T0S)
        arr_t, arr_r = crawl_ts.get(url), crawl_rc.get(url)
        if not arr_t:
            continue
        j = bisect.bisect_left(arr_t, ts)
        if j >= len(arr_t):          # ghé sau lần crawl sản phẩm cuối: không có snapshot nào làm cận trên
            continue
        ub = arr_r[j]                # số đánh giá ở snapshot đầu tiên >= lúc ghé (không giảm -> là cận trên)
        if n > ub:
            bad("reviews_per_visit_gt_rate_cnt", f"{url} @ {obs}: {n} > {ub}")

    # ------------------------------------------------------------------ so với seed
    S = seed["seed_summary"]
    L = list(ref.values())
    sp = [x["sp"] for x in L if x.get("sp")]
    l1 = Counter(x.get("cat", "").split(" > ")[0] for x in L)
    sold = [x["sold"] for x in L]
    rated = [x for x in L if x["rc"] > 0]
    brand_ph = sum(1 for x in L if x["brand"] in ("", "OEM", "No Brand")) / len(L)
    sizes = np.sort(np.array([c for s, c in seller_listings.items() if s]))[::-1]

    def top_share(arr, p):
        k = max(1, int(len(arr) * p))
        return float(arr[:k].sum() / arr.sum())

    rev_sorted = np.sort(np.array(list(seller_rev.values())))[::-1]
    sa_off = {}
    tp = os.path.join(a.data, "truth", "sellers.csv.gz")
    if os.path.exists(tp):
        for row in csv.DictReader(gzip.open(tp, "rt", encoding="utf-8")):
            sa_off[row["name"]] = row["is_official"] == "1"
    active_sellers = [s for s in seller_listings if s]
    off_share_sellers = sum(sa_off.get(s, False) for s in active_sellers) / max(len(active_sellers), 1)
    off_share_rev = sum(v for s, v in seller_rev.items() if sa_off.get(s)) / max(sum(seller_rev.values()), 1)
    # KS giá theo lá: max |F_gen(q_seed) - p|
    leaf_seed = {x["path"]: x for x in seed["categories"]["leaves"] if "sell_price_q" in x}
    by_leaf = defaultdict(list)
    for x in L:
        if x.get("sp") and x.get("cat") in leaf_seed:
            by_leaf[x["cat"]].append(x["sp"])
    ks = []
    for path, vals in by_leaf.items():
        if len(vals) < 30:
            continue
        v = np.sort(vals)
        d = max(abs(np.searchsorted(v, float(qv), side="right") / len(v) - float(p))
                for p, qv in leaf_seed[path]["sell_price_q"].items() if qv)
        ks.append(d)
    hhi = []
    leaf_brand = defaultdict(Counter)
    for x in L:
        if x["brand"] not in ("", "OEM", "No Brand"):
            leaf_brand[x.get("cat", "")][x["brand"]] += 1
    for c in leaf_brand.values():
        tot = sum(c.values())
        if tot >= 30:
            hhi.append(sum((v / tot * 100) ** 2 for v in c.values()))
    # verdict khuyến mãi (cùng quy tắc mart 07)
    sale_set = set(SALE_DAYS.values())
    verdicts = {}
    for name, D in SALE_DAYS.items():
        base = [d for d in range(max(0, D - 30), D) if d not in sale_set]
        if not base:
            continue
        ref_s = np.nanmedian(sell_day[:, base], axis=1)
        ref_l = np.nanmedian(list_day[:, base], axis=1)
        s_d, l_d, d_d = sell_day[:, D], list_day[:, D], disc_day[:, D]
        present = ~np.isnan(s_d)
        nodata = present & np.isnan(ref_s)
        ok = present & ~np.isnan(ref_s)
        drop = 1 - s_d / ref_s
        fake = ok & (l_d >= ref_l * 1.10) & (drop < 0.05)
        real = ok & ~fake & (drop >= 0.05)
        nominal = ok & ~fake & ~real & (d_d >= 10)
        none = ok & ~fake & ~real & ~nominal
        verdicts[name] = {"giảm giá ảo": int(fake.sum()), "giảm thật": int(real.sum()),
                          "giảm danh nghĩa": int(nominal.sum()), "không giảm": int(none.sum()),
                          "không đủ dữ liệu": int(nodata.sum())}
    # chỉ số theo thứ: bỏ ngày bị bộ sinh / crawler làm lệch có chủ đích (3 ngày trước sale bị giảm ~15%,
    # ngày sale, ngày sau sale dồn số, ngày crawler ngừng + ngày sau), rồi khử xu hướng bằng tỉ số với trung bình
    # 7 ngày quanh nó (chỉ tính ngày hợp lệ) -> trung bình tỉ số theo thứ, chuẩn hóa về trung bình 1.
    skip = {0, OUTAGE_H[0] // 24, OUTAGE_H[0] // 24 + 1}
    for D in SALE_DAYS.values():
        skip.update(range(D - 3, D + 2))
    good = [d for d in range(DAYS) if d not in skip]
    ratios = [[] for _ in range(7)]
    for d in good:
        win = [units_exact_day[k] for k in range(d - 3, d + 4) if k in good and k != d and 0 <= k < DAYS]
        if len(win) >= 4 and np.mean(win) > 0:
            ratios[(T0.weekday() + d) % 7].append(units_exact_day[d] / np.mean(win))
    dow = np.array([np.mean(r) if r else np.nan for r in ratios])

    def lift(arr, D, k=0):
        return float(arr[D + k] / np.median(arr[max(0, D - 14):D])) if D + k < DAYS else None
    sale_lift = {n: {"units": lift(units_day, D), "units_next_day": lift(units_day, D, 1),
                     "revenue": lift(revenue_day, D)} for n, D in SALE_DAYS.items() if D > 3}
    gen = {
        "product_messages": total, "unique": uniq, "dup": dup, "products": len(latest),
        "leaf_categories": len([c for c in cats if c]), "unchanged_share": same / max(pairs, 1),
        "field_change_rate": {k: fchg[k] / max(pairs, 1) for k in FIELDS},
        "sell_price_q": q(sp), "discount_share": sum(1 for x in L if x.get("disc", 0) > 0) / len(L),
        "sold_zero_share": sum(1 for s in sold if s == 0) / len(L), "sold_q": q(sold),
        "rated_share": len(rated) / len(L), "rate_cnt_q": q([x["rc"] for x in rated]),
        "rate_5_share": sum(1 for x in rated if x["rate"] == 5.0) / max(len(rated), 1),
        "brand_placeholder_share": brand_ph,
        "l1_share": {k: v / len(L) for k, v in l1.most_common()},
        "sellers_active": len(sizes), "seller_top1_share": top_share(sizes, 0.01),
        "seller_top10_share": top_share(sizes, 0.10),
        "seller_revenue_top1_share": top_share(rev_sorted, 0.01) if len(rev_sorted) else None,
        "official_share_sellers": off_share_sellers, "official_share_revenue": off_share_rev,
        "price_ks_by_leaf_q": q(ks) if ks else None, "brand_hhi_by_leaf_q": q(hhi) if hhi else None,
        "daily_messages": per_day.tolist(), "daily_products_observed": prod_day.tolist(),
        "daily_revenue_proxy": revenue_day.tolist(), "sale_day_revenue_lift_vs_14d_median": sale_lift,
        "weekday_units_index": (dow / np.nanmean(dow)).tolist(), "promo_verdicts": verdicts,
        "daily_units_proxy": units_day.tolist(), "ref_day": REF_DAY, "products_at_ref_day": len(ref),
        "reviews": {"messages": rv_total, "dup": rv_dup, "distinct": len(keys),
                    "products_with_reviews": len(rv_per_product), "per_product_q": q(list(rv_per_product.values())),
                    "stars": {k: v / max(len(keys), 1) for k, v in sorted(stars.items())},
                    "comment_empty_by_star": {k: empty_by_star[k] / total_by_star[k] for k in sorted(total_by_star)},
                    "images_share": 1 - img_c[0] / max(len(keys), 1), "props_n": dict(props_c),
                    "misaligned_share": misaligned / max(rv_total - rv_dup, 1), "users_distinct": len(users),
                    "visits": len(visits)},
    }
    out = {"invariants": dict(inv), "invariant_examples": ex, "generated": gen}
    json.dump(out, open(os.path.join(a.data, "validation.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    charts(gen, seed, seller_listings, a.figures)
    report(gen, inv, ex, S, seed, man, a.report, a.data)
    print(json.dumps({"invariants": dict(inv), "unchanged": round(gen["unchanged_share"], 4),
                      "reviews_distinct": len(keys)}, ensure_ascii=False))
    sys.exit(1 if inv else 0)


# ---------------------------------------------------------------------- biểu đồ
def day_ticks():
    ds = list(range(0, DAYS, 7))
    return ds, [(T0 + timedelta(days=d)).strftime("%d/%m") for d in ds]


def charts(gen, seed, seller_listings, figdir):
    S = seed["seed_summary"]
    # 1. phân phối giá
    f, ax = V.fig()
    gq = gen["sell_price_q"]
    sq = S["overall"]["sell_price_q"]
    ps = [float(p) for p in sq]
    ax.plot([sq[p] for p in sq], ps, marker="o", color=V.SERIES[1], label="Seed Tiki thật (26.467 sản phẩm)")
    ax.plot([gq[p] for p in gq], ps, marker="o", color=V.SERIES[0], label="Giả lập")
    ax.set_xscale("log")
    ax.set_xlabel("Giá bán (₫, thang log)")
    ax.set_ylabel("Phân vị")
    ax.set_title("Phân phối giá bán: giả lập bám sát seed", pad=14)
    ax.legend(loc="lower right")
    V.save(f, os.path.join(figdir, "price_quantiles.png"))
    # 2. tỉ trọng danh mục cấp 1
    seed_l1 = dict(S["l1_share"])
    keys = [k for k, _ in sorted(gen["l1_share"].items(), key=lambda kv: -kv[1])][:14][::-1]
    f, ax = V.fig(8, 5.2)
    y = np.arange(len(keys))
    ax.barh(y + 0.2, [seed_l1.get(k, 0) * 100 for k in keys], 0.38, color=V.SERIES[1], label="Seed")
    ax.barh(y - 0.2, [gen["l1_share"][k] * 100 for k in keys], 0.38, color=V.SERIES[0], label="Giả lập")
    ax.set_yticks(y, keys)
    ax.set_xlabel("% sản phẩm")
    ax.grid(axis="y", visible=False)
    ax.set_title("Tỉ trọng danh mục cấp 1 (lệch, không chia đều)", pad=14)
    ax.legend(loc="lower right")
    V.save(f, os.path.join(figdir, "l1_share.png"))
    # 3. Lorenz seller
    f, ax = V.fig(6, 5)
    for sizes, color, lab in ((np.array([s["n"] for s in seed["sellers"] if s["name"]], float), V.SERIES[1], "Seed"),
                              (np.array([c for s, c in seller_listings.items() if s], float), V.SERIES[0], "Giả lập")):
        s = np.sort(sizes)[::-1]
        x = np.arange(1, len(s) + 1) / len(s) * 100
        ax.plot(x, np.cumsum(s) / s.sum() * 100, color=color, label=f"{lab} ({len(s):,} seller)".replace(",", "."))
    ax.set_xscale("log")
    ax.set_xlabel("% seller lớn nhất (thang log)")
    ax.set_ylabel("% sản phẩm nắm giữ")
    ax.set_title("Thị phần seller: top 1% và top 10%", pad=14)
    ax.legend(loc="lower right")
    V.save(f, os.path.join(figdir, "seller_lorenz.png"))
    # 4. phân phối sao
    rs = dict((int(k), v) for k, v in seed["reviews"]["stars"])
    tot = sum(rs.values())
    f, ax = V.fig(7, 4)
    x = np.arange(1, 6)
    ax.bar(x - 0.2, [rs.get(i, 0) / tot * 100 for i in x], 0.38, color=V.SERIES[1], label="Seed (13.059 review)")
    ax.bar(x + 0.2, [gen["reviews"]["stars"].get(i, 0) * 100 for i in x], 0.38, color=V.SERIES[0], label="Giả lập")
    ax.set_xticks(x, [f"{i}★" for i in x])
    ax.set_ylabel("% review")
    ax.grid(axis="x", visible=False)
    ax.set_title("Phân phối số sao", pad=14)
    ax.legend(loc="upper left")
    V.save(f, os.path.join(figdir, "stars.png"))
    # 5. doanh thu ước tính theo ngày + ngày sale
    f, ax = V.fig(9, 4)
    days = np.arange(DAYS)
    ax.plot(days, np.array(gen["daily_revenue_proxy"]) / 1e9, color=V.SERIES[0])
    for n, D in SALE_DAYS.items():
        ax.axvline(D, color=V.AXIS, lw=1, ls="--", zorder=0)
        ax.text(D, ax.get_ylim()[1] * 0.97, n, ha="center", va="top", color=V.INK2, fontsize=8,
                bbox={"fc": V.SURFACE, "ec": "none", "pad": 1})
    ax.set_xticks(*day_ticks())
    ax.set_ylabel("Tỉ ₫ (Δ đã bán × giá bán)")
    ax.set_title("Doanh thu ước tính theo ngày: đỉnh ngày sale, dồn số ngày sau sale", pad=14)
    V.save(f, os.path.join(figdir, "daily_revenue.png"))
    # 6. số message theo ngày
    f, ax = V.fig(9, 3.6)
    ax.bar(days, gen["daily_messages"], 0.8, color=V.SERIES[0])
    ax.set_xticks(*day_ticks())
    ax.set_ylabel("message / ngày")
    ax.grid(axis="x", visible=False)
    ax.set_title("Số snapshot theo ngày (ngày 18/10: crawler ngừng 10 giờ)", pad=14)
    V.save(f, os.path.join(figdir, "daily_messages.png"))
    # 7. tỉ lệ thay đổi theo trường
    sf = S["field_change_rate"]
    keys = [k for k in ("sellerRateCount", "seller", "sellerRate", "sellPrice", "discount", "sold",
                        "productRateCount", "productRate", "price", "title", "categoryTree", "warranty", "brand")]
    f, ax = V.fig(8, 5.2)
    y = np.arange(len(keys))[::-1]
    ax.barh(y + 0.2, [sf.get(k, 0) * 100 for k in keys], 0.38, color=V.SERIES[1], label="Seed (cặp hợp lệ)")
    ax.barh(y - 0.2, [gen["field_change_rate"].get(k, 0) * 100 for k in keys], 0.38, color=V.SERIES[0],
            label="Giả lập")
    ax.set_yticks(y, keys)
    ax.set_xlabel("% cặp snapshot liền nhau có trường thay đổi")
    ax.grid(axis="y", visible=False)
    ax.set_title(f"Tỉ lệ thay đổi theo trường (không đổi: seed {S['unchanged_share'] * 100:.1f}%, "
                 f"giả lập {gen['unchanged_share'] * 100:.1f}%)", pad=14)
    ax.legend(loc="lower right")
    V.save(f, os.path.join(figdir, "field_change.png"))
    # 8. verdict khuyến mãi
    vd = gen["promo_verdicts"]
    cats = ["giảm thật", "giảm danh nghĩa", "giảm giá ảo", "không giảm"]
    f, ax = V.fig(8, 4)
    x = np.arange(len(vd))
    for k, c in enumerate(cats):
        ax.bar(x + (k - 1.5) * 0.2, [vd[e][c] for e in vd], 0.19, color=V.SERIES[k], label=c)
    ax.set_xticks(x, list(vd))
    ax.set_ylabel("số sản phẩm")
    ax.grid(axis="x", visible=False)
    ax.set_title("Verdict khuyến mãi theo ngày sale (quy tắc của mart_sale_event_product)", pad=14)
    ax.legend(ncol=4, loc="upper left", bbox_to_anchor=(0, -0.1))
    V.save(f, os.path.join(figdir, "promo_verdicts.png"))


# ---------------------------------------------------------------------- báo cáo
def report(gen, inv, ex, S, seed, man, path, data_dir):
    def pct(x):
        return f"{x * 100:.1f}%" if x is not None else "–"

    def num(x):
        return V.fmt_int(x) if x is not None else "–"

    o = S["overall"]
    rv = gen["reviews"]
    lines = ["# Kiểm chứng bộ dữ liệu benchmark", "",
             f"> Sinh tự động bởi `dataset/validate.py` từ `benchmark/{os.path.relpath(os.path.abspath(data_dir), os.path.join(HERE, '..')).replace(os.sep, '/')}` "
             f"(scale {man['scale']}, seed {man['seed']}). Không sửa tay.", "",
             "## 1. Bất biến cứng", "",
             "| Bất biến | Lỗi |", "|---|---|"]
    for k in ("not_sorted", "dup_not_identical", "dup_url_observed_at", "sold_decreased", "rate_cnt_decreased",
              "rate_cnt_gt_sold", "review_orphan_product", "review_before_first_snapshot",
              "reviews_per_visit_gt_rate_cnt", "review_older_than_account", "count_mismatch_manifest"):
        lines.append(f"| `{k}` | {inv.get(k, 0)}{' — ví dụ: ' + str(ex[k]) if k in ex else ''} |")
    lines += ["", f"Tổng: **{gen['product_messages']:,}** message sản phẩm ({gen['unique']:,} duy nhất + {gen['dup']:,} "
              f"bản gửi lặp), **{gen['products']:,}** sản phẩm, **{gen['leaf_categories']}** danh mục lá đang dùng "
              f"(100 lá gốc + lá mới của SCD2 nếu có). Review: {rv['messages']:,} message, {rv['distinct']:,} review khác nhau, "
              f"{rv['dup']:,} bản gửi lặp, {rv['visits']:,} lần ghé.".replace(",", "."), "",
              "## 2. So với seed Tiki thật", "",
             f"Trạng thái giả lập lấy ở snapshot cuối cùng **trước hết ngày {(T0 + timedelta(days=REF_DAY)).strftime('%d/%m')}** "
             f"(ngày thường, {gen['products_at_ref_day']:,} sản phẩm) — snapshot cuối của khung thời gian rơi vào Black Friday nên "
             "giá và % giảm sẽ lệch.".replace(",", "."), "",
              "| Đặc tính | Seed | Giả lập |", "|---|---|---|",
              f"| Cặp snapshot liền nhau giống hệt | {pct(S['unchanged_share'])} | **{pct(gen['unchanged_share'])}** (mục tiêu 50%) |",
              f"| Giá bán p10 / p50 / p90 / p99 (₫) | {num(o['sell_price_q']['0.1'])} / {num(o['sell_price_q']['0.5'])} / {num(o['sell_price_q']['0.9'])} / {num(o['sell_price_q']['0.99'])} | {num(gen['sell_price_q']['0.1'])} / {num(gen['sell_price_q']['0.5'])} / {num(gen['sell_price_q']['0.9'])} / {num(gen['sell_price_q']['0.99'])} |",
              f"| KS giá theo lá (trung vị / p90; 0 = trùng seed) | — | {gen['price_ks_by_leaf_q']['0.5']:.3f} / {gen['price_ks_by_leaf_q']['0.9']:.3f} |" if gen["price_ks_by_leaf_q"] else "| KS giá theo lá | – | – |",
              f"| Sản phẩm đang giảm giá | {pct(o['discount_share'])} | {pct(gen['discount_share'])} |",
              f"| Đã bán = 0 | {pct(o['sold_zero_share'])} | {pct(gen['sold_zero_share'])} |",
              f"| Đã bán p75 / p90 / p99 | {num(o['sold_q']['0.75'])} / {num(o['sold_q']['0.9'])} / {num(o['sold_q']['0.99'])} | {num(gen['sold_q']['0.75'])} / {num(gen['sold_q']['0.9'])} / {num(gen['sold_q']['0.99'])} |",
              f"| Có đánh giá | {pct(o['rated_share'])} | {pct(gen['rated_share'])} |",
              f"| Số đánh giá p50 / p90 / p99 | {num(o['rate_cnt_q']['0.5'])} / {num(o['rate_cnt_q']['0.9'])} / {num(o['rate_cnt_q']['0.99'])} | {num(gen['rate_cnt_q']['0.5'])} / {num(gen['rate_cnt_q']['0.9'])} / {num(gen['rate_cnt_q']['0.99'])} |",
              f"| Brand `OEM` / `No Brand` / trống | {pct(S['brand_placeholder_share'])} | {pct(gen['brand_placeholder_share'])} |",
              f"| Seller: top 1% / top 10% nắm % sản phẩm | {pct(S['seller_top1_share'])} / {pct(S['seller_top10_share'])} | {pct(gen['seller_top1_share'])} / {pct(gen['seller_top10_share'])} |",
              f"| Sao 5★ / 1★ | {pct(dict(seed['reviews']['stars']).get(5, 0) / 13059)} / {pct(dict(seed['reviews']['stars']).get(1, 0) / 13059)} | {pct(rv['stars'].get(5, 0))} / {pct(rv['stars'].get(1, 0))} |",
              f"| Review có ảnh | {pct(1 - dict(seed['reviews']['images_n']).get(0, 0) / 13059)} | {pct(rv['images_share'])} |",
              f"| Review lệch cột rate_time | {pct(seed['reviews']['misaligned_rate_time_share'])} | {pct(rv['misaligned_share'])} |",
              "", "## 3. Đặc tính dashboard cần", "",
              f"- Official: {pct(gen['official_share_sellers'])} số seller đang bán, **{pct(gen['official_share_revenue'])}** doanh thu ước tính.",
              "- Lượng bán quan sát được (Δ đã bán, gán vào ngày crawl thấy nó) so với trung vị 14 ngày trước: "
              + ", ".join(f"{k} ×{v['units']:.1f} (hôm sau ×{v['units_next_day']:.1f})" if v["units_next_day"] else f"{k} ×{v['units']:.1f}"
                          for k, v in gen["sale_day_revenue_lift_vs_14d_median"].items()) + ".",
              f"- Chỉ số lượng bán theo thứ (T2…CN, trung bình = 1, chỉ sản phẩm đã bán < 1000, bỏ 3 ngày trước sale, ngày sale, ngày sau sale và ngày crawler ngừng, khử xu hướng bằng trung bình 7 ngày; bộ sinh dùng 0.96 / 0.95 / 0.97 / 0.98 / 1.01 / 1.06 / 1.07): " + " / ".join(f"{x:.2f}" for x in gen["weekday_units_index"]) + ".",
              f"- HHI brand theo lá (trung vị / p90): {gen['brand_hhi_by_leaf_q']['0.5']:.0f} / {gen['brand_hhi_by_leaf_q']['0.9']:.0f}." if gen["brand_hhi_by_leaf_q"] else "- HHI: –",
              "- Verdict khuyến mãi (quy tắc mart 07): " + "; ".join(f"{e}: " + ", ".join(f"{k} {v}" for k, v in d.items()) for e, d in gen["promo_verdicts"].items()) + ".",
              "", "## 4. Biểu đồ", ""]
    for fn, cap in (("price_quantiles", "Phân vị giá bán"), ("l1_share", "Tỉ trọng danh mục cấp 1"),
                    ("seller_lorenz", "Đường Lorenz seller"), ("field_change", "Tỉ lệ thay đổi theo trường"),
                    ("stars", "Phân phối sao"), ("daily_messages", "Snapshot theo ngày"),
                    ("daily_revenue", "Doanh thu ước tính theo ngày"), ("promo_verdicts", "Verdict khuyến mãi")):
        lines += [f"![{cap}](figures/{fn}.png)", ""]
    open(path, "w", encoding="utf-8").write("\n".join(lines))


if __name__ == "__main__":
    main()
