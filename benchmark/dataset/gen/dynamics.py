"""
Mô phỏng 1 sản phẩm theo giờ trong khung 88 ngày, rồi "chạy crawler" lên nó:
  giá (đổi giá, ngày sale, giảm giá ảo, tăng giá sau sale) -> lượng bán Poisson không đồng nhất
  -> rating (mỗi lượt mua để lại đánh giá với xác suất rating_p, trễ 2–10 ngày) -> lịch crawl thích ứng
  (giãn khi không đổi, đặt lại khi đổi) + lỗi selector -> message đúng định dạng refresh_crawler.
Review: comment_crawler ghé sau snapshot đầu tiên, trả các review mới nhất (giới hạn số trang), 10% ghé lần 2.
"Đã bán" và số đánh giá là bộ đếm lũy kế: KHÔNG giảm ở bất kỳ message nào.
"""
import numpy as np

from . import formats as F
from .common import H, HOUR_US, OUTAGE_H, SALE_DAYS, T0_US, h01, rng_for, tiki_round

FAIL = {"seller_blank": 0.03, "sell_zero": 0.004, "sell_undefined": 0.001, "cat_none": 0.008,
        "brand_none": 0.003, "desc_none": 0.004, "ainfo_none": 0.003}
STATUS = {5: "Cực kì hài lòng", 4: "Hài lòng", 3: "Bình thường", 2: "Không hài lòng", 1: "Rất không hài lòng"}
EMPTY_BY_STAR = {5: 0.62, 4: 0.67, 3: 0.36, 2: 0.065, 1: 0.027}
FASHION = ("Thời trang", "Giày", "Túi", "Phụ kiện thời trang", "Balo")
SALE_LIST = list(SALE_DAYS.values())


def _stars(rng, n, p_five, p_bad):
    u = rng.random(n)
    bad = u < p_bad
    five = (~bad) & (u < p_bad + (1 - p_bad) * p_five)
    rest = rng.random(n)
    s = np.where(five, 5, np.where(rest < 0.86, 4, 3))
    b = rng.random(n)
    return np.where(bad, np.where(b < 0.6, 1, np.where(b < 0.85, 2, 3)), s).astype(np.int8)


def price_timeline(P, i, rng, lam, A, Z):
    """-> (list_h, sell_h) giá gốc / giá bán theo giờ cho [A, Z)."""
    n = Z - A
    L0 = float(P["list_price"][i])
    d0 = float(P["base_disc"][i])
    style = int(P["price_style"][i])
    lst = np.full(n, L0)
    sell = np.full(n, float(tiki_round(L0 * (1 - d0 / 100), style)))
    # đổi giá thường ngày
    n_ev = rng.poisson(P["reprice_day"][i] * lam * n / 24.0)
    if n_ev:
        for t in np.sort(rng.integers(0, n, n_ev)):
            Lc = lst[t]
            if rng.random() < 0.15:
                Lc = tiki_round(Lc * rng.uniform(0.92, 1.10), style)
            d = 0.0 if rng.random() < 0.35 else float(np.clip(d0 + rng.normal(0, 7), 0, 60))
            lst[t:] = Lc
            sell[t:] = tiki_round(Lc * (1 - d / 100), style)
    # ngày sale
    fake = bool(P["fake"][i])
    for k, day in enumerate(SALE_LIST):
        if not P["sale_part"][i][k]:
            continue
        s0, s1 = day * 24 - int(rng.integers(0, 12)), day * 24 + 24 + int(rng.integers(0, 6))
        a, b = max(s0 - A, 0), min(s1 - A, n)
        if fake:
            f0 = max(day * 24 - 7 * 24 - A, 0)                   # nâng giá gốc 7 ngày trước sale
            if b > f0:
                lst[f0:b] = np.maximum(lst[f0:b], tiki_round(lst[f0] * rng.uniform(1.15, 1.40), style))
                sell[a:b] = sell[a:b] * rng.uniform(0.98, 1.0)
        elif b > a:
            base_d = 1 - sell[a] / lst[a]
            dsale = min(0.7, base_d + rng.uniform(0.08, 0.30))
            sell[a:b] = tiki_round(lst[a] * (1 - dsale), style)
            if rng.random() < 0.15 and b < n:                     # tăng giá sau sale
                c = min(b + int(rng.integers(5, 10)) * 24, n)
                sell[b:c] = tiki_round(sell[b] * rng.uniform(1.05, 1.15), style)
    return lst, np.minimum(sell, lst)


def simulate(ctx, i, emit_product, emit_review, stats=None):
    P, sa = ctx["P"], ctx["sa"]
    url = int(P["url_id"][i])
    # 4 luồng ngẫu nhiên độc lập: đổi 1 tham số (vd lam -> số lần đổi giá) không xô lệch các luồng khác,
    # nhờ vậy hiệu chỉnh hội tụ êm (trước đây đổi lam làm số review nhảy ~15%)
    rng = rng_for(ctx["seed"], "dyn", url)          # bán + đánh giá
    rng_p = rng_for(ctx["seed"], "price", url)      # đổi giá / sale / giảm giá ảo
    rng_c = rng_for(ctx["seed"], "crawl", url)      # lịch crawl, lỗi selector, gửi lặp
    rng_v = rng_for(ctx["seed"], "visit", url)      # lượt ghé của comment crawler
    A = max(int(P["launch_h"][i]), 0)
    Z = int(min(P["delist_h"][i], H))
    if Z - A < 2:
        return None
    lam, m = ctx["lam"], ctx["m"]
    n = Z - A
    hours = np.arange(A, Z)
    lst, sell = price_timeline(P, i, rng_p, lam, A, Z)
    # cường độ bán theo giờ
    inten = P["rate_day"][i] / 24.0 * ctx["g"][A:Z]
    if P["launch_h"][i] >= 0:
        inten = inten * np.clip((hours - P["launch_h"][i]) / (24 * rng.uniform(7, 21)), 0.05, 1.0)
    if P["rising"][i]:
        inten = inten * np.exp(np.log(rng.uniform(3, 6)) * hours / H)
    for k, day in enumerate(SALE_LIST):
        a, b = day * 24 - A, day * 24 + 24 - A
        if P["sale_part"][i][k] and b > 0 and a < n:
            inten[max(a, 0):min(b, n)] *= rng.uniform(3, 8)
        pa = max(a - 72, 0)
        if a > 0 and pa < n:
            inten[pa:min(a, n)] *= 0.85
    inten = inten * np.power(sell / sell[0], -P["elasticity"][i])
    sales = rng.poisson(np.minimum(inten, 1e6))
    sold_cum = int(P["S0"][i]) + np.cumsum(sales)
    # rating: mỗi lượt mua để lại đánh giá với xác suất rating_p, trễ 2–10 ngày
    rp = float(P["rating_p"][i])
    new_r = rng.binomial(sales, rp)
    ev = np.repeat(hours, new_r).astype(float)
    ev = ev + rng.uniform(48, 240, ev.size)
    ev = np.sort(ev[ev < Z])
    p5, pb = float(P["p_five"][i]), float(P["p_bad"][i])
    R0 = int(P["R0"][i])
    st0 = _stars(rng, R0, p5, pb)
    st_new = _stars(rng, ev.size, p5, pb)
    sum0 = int(st0.sum())
    cs_new = np.concatenate([[0], np.cumsum(st_new)])
    # chuỗi seller
    si = int(P["seller"][i])
    sname = ctx["sellers"][si]["name"]
    scnt, sr10 = ctx["scnt"][si], ctx["sr10"][si]
    leaf_path = ctx["leaves"][int(P["leaf"][i])]["path"]
    leaf2 = ctx["leaves"][int(P["leaf2"][i])]["path"] if P["leaf2"][i] >= 0 else None
    bdisp = P["brand_display"][i]
    bdisp = None if bdisp in ("",) else bdisp
    ainfo = P["ainfo"][i]
    desc = P["description"][i]
    # lịch crawl thích ứng
    I_base = float(np.clip(12.0 * 8.0 ** (1.0 - P["u"][i]), 12, 96)) * m
    I_max = max(I_base, 96.0 * m)
    t = A + (rng_c.uniform(1, 24) if P["launch_h"][i] >= 0 else rng_c.uniform(0, I_base))
    interval = I_base
    prev = None
    crawls = []
    pairs = same = 0
    p_dup = ctx["p_dup"]
    while t < Z:
        if OUTAGE_H[0] <= t < OUTAGE_H[1]:
            t = OUTAGE_H[1] + rng_c.uniform(0, 3)
            continue
        h = int(t)
        j = h - A
        f = rng_c.random(7)
        L, S = lst[j], sell[j]
        if L > S and round((1 - S / L) * 100) >= 1:
            price, disc = F.vnd(L), F.discount(round((1 - S / L) * 100))
        else:
            price = disc = None
        if f[1] < FAIL["sell_zero"]:
            sp, price, disc = 0.0, None, None
        elif f[2] < FAIL["sell_undefined"]:
            sp = "undefined"
        else:
            sp = F.sell_price(S)
        k = R0 + int(np.searchsorted(ev, t, side="right"))
        if k > 0:
            prate, pcnt = F.product_rate((sum0 + cs_new[k - R0]) / k), k
        else:
            prate = pcnt = None
        if f[0] < FAIL["seller_blank"]:
            seller, srate, scount = None, F.NO_RATING, F.NO_RATING
        else:
            c = int(scnt[h])
            seller = sname
            if c <= 0:
                srate = scount = F.NO_RATING
            else:
                srate, scount = F.seller_rate(sr10[h] / 10.0), F.seller_rate_count(c)
        title = P["title2"][i] if 0 <= P["scd_title_h"][i] <= h else P["title"][i]
        warranty = P["warranty2"][i] if 0 <= P["scd_warranty_h"][i] <= h else P["warranty"][i]
        cat = leaf2 if (leaf2 and P["scd_leaf_h"][i] <= h) else leaf_path
        msg = (title, None if f[4] < FAIL["brand_none"] else bdisp, price, disc, sp, F.sold(sold_cum[j]),
               prate, pcnt, None if f[3] < FAIL["cat_none"] else cat, P["origin"][i], P["made_in"][i], warranty,
               None if f[5] < FAIL["desc_none"] else desc, seller, srate, scount,
               None if f[6] < FAIL["ainfo_none"] else ainfo)
        ts = T0_US + int(t * HOUR_US)
        unchanged = msg == prev
        if prev is not None:
            pairs += 1
            same += unchanged
        prev = msg
        dupe = rng_c.random() < p_dup                               # luôn rút -> chạy thử / chạy thật cùng quỹ đạo
        if emit_product is not None:
            emit_product(ts, url, msg, 0)
            if dupe:
                emit_product(ts, url, msg, 1)
        crawls.append(t)
        interval = min(interval * 1.3, I_max) if unchanged else I_base
        t += interval * rng_c.uniform(0.85, 1.15)
    if stats is not None:
        stats["pairs"] += pairs
        stats["same"] += same
        stats["msgs"] += len(crawls)
    if not crawls:
        return None
    # ------------------------------------------------------------------ review (comment_crawler)
    R_end = R0 + ev.size
    n_rev = 0
    seen_lo = seen_hi = 0
    if R_end > 0 and (emit_review is not None or stats is not None):
        t_first, t_last = crawls[0] + 1.0, min(Z, H) - 0.5
        visits = []
        for _ in range(6):
            tv = rng_v.uniform(t_first, t_last) if t_last > t_first else None
            if tv is not None and R0 + np.searchsorted(ev, tv, side="right") > 0:
                visits.append(tv)
                break
        if visits and rng_v.random() < 0.10 and t_last > visits[0] + 48:
            visits.append(rng_v.uniform(visits[0] + 48, t_last))
        if visits:
            cap = max(1, int(round(rng_v.lognormal(np.log(ctx["cap_med"]), 0.9))))
            r_times = np.concatenate([_hist_times(rng_v, R0, int(P["launch_h"][i])), ev])
            r_stars = np.concatenate([st0, st_new])
            for vi, tv in enumerate(visits):
                kk = R0 + int(np.searchsorted(ev, tv, side="right"))
                lo = max(0, kk - cap)                             # trang review: mới nhất trước
                # số review KHÁC NHAU = hợp các khoảng [lo, kk) của mọi lần ghé
                n_rev += (kk - lo) if vi == 0 else max(0, kk - max(lo, seen_hi))
                seen_lo, seen_hi = (lo, kk) if vi == 0 else (seen_lo, max(seen_hi, kk))
                if stats is not None:
                    stats["review_msgs"] += kk - lo
                if emit_review is not None:
                    _emit_reviews(ctx, i, url, tv, r_times, r_stars, lo, kk, emit_review)
    if stats is not None:
        stats["reviews"] += n_rev
    return {"url_id": url, "n_crawls": len(crawls), "sold_end": int(sold_cum[-1]), "R_end": int(R_end),
            "pairs": pairs, "same": same, "first_t": crawls[0], "n_rev": n_rev}


def _hist_times(rng, R0, launch_h):
    """Thời điểm (giờ, âm = trước T0) của R0 đánh giá lịch sử: rải từ lúc lên sàn tới T0, dày hơn gần đây."""
    if R0 <= 0:
        return np.zeros(0)
    span = max(-launch_h, 24)
    return np.sort(-span * (1 - rng.beta(1.4, 1.0, R0)))


def _emit_reviews(ctx, i, url, tv, r_times, r_stars, lo, hi, emit_review):
    P, U = ctx["P"], ctx["users"]
    l1 = P["l1"][i]
    fashion = any(l1.startswith(x) for x in FASHION)
    props_cfg = ctx["props_cfg"](i)
    ts = T0_US + int(tv * HOUR_US)
    obs = F.iso(ts)
    used = set()
    for j in range(lo, hi):
        r = rng_for(ctx["seed"], "review", url, j)               # thuộc tính cố định của review j
        star = int(r_stars[j])
        need_days = (-r_times[j]) / 24.0 if r_times[j] < 0 else 0.0
        u = min(int(np.searchsorted(U["cdf"], r.random())), len(U["cdf"]) - 1)
        if U["join_days"][u] < need_days or (u in used and r.random() > 0.003):
            pool = ctx["users_by_join"]
            start = int(np.searchsorted(U["join_days"][pool], need_days))
            u = int(pool[start + int(r.integers(max(len(pool) - start, 1)))]) if start < len(pool) else int(pool[-1])
        used.add(u)
        status = STATUS[star] if r.random() > 0.006 else STATUS[max(1, min(5, star + int(r.choice([-1, 1]))))]
        comment = "" if r.random() < EMPTY_BY_STAR[star] else ctx["comment"](l1, star, r)
        n_img = 0
        if r.random() < (0.18 if fashion else 0.11):
            n_img = int(r.choice([1, 1, 1, 1, 1, 1, 2, 2, 3, 3, 4, 5]))
        imgs = [f'background-image: url("https://salt.tikicdn.com/cache/w280/ts/review/'
                f'{r.integers(256):02x}/{r.integers(256):02x}/{r.integers(1 << 62):016x}{r.integers(1 << 62):016x}.jpg");'
                for _ in range(n_img)]
        props = props_cfg(r)
        age_s = (tv - r_times[j]) * 3600.0
        rate_time = "Đánh giá vào " + F.relative_vi(age_s)
        if r.random() < 0.013 and props:                       # không có 'Đã dùng ...' -> lệch cột như crawler
            rate_time, use_time, props = props[-1], rate_time, props[:-1]
        else:
            use_time = F.use_time(_use_hours(r))
        join_age = U["join_days"][u] + tv / 24.0
        emit_review(ts, url, (url, U["name"][u], F.joined(join_age), f"{U['written'][u]} Đánh giá",
                              f"{U['thanked'][u]} Lượt cảm ơn", star, status, comment, imgs, rate_time, use_time,
                              props, obs))


def _use_hours(r):
    k = r.random()
    if k < 0.07:
        return r.uniform(1, 59) / 60
    if k < 0.28:
        return r.uniform(1, 23)
    if k < 0.72:
        return r.uniform(1, 29) * 24
    if k < 0.992:
        return r.uniform(1, 11.9) * 30 * 24
    return r.uniform(12, 24) * 30 * 24
