"""
Danh mục tĩnh: 100 danh mục lá, brand, seller, sản phẩm (biến ẩn + thuộc tính tĩnh) và chuỗi thời gian theo seller.
Mọi phân phối lấy từ seed (benchmark/dataset/seed/) theo từng danh mục lá ; tất định theo SEED.
"""
import re

import numpy as np

from . import names as N
from . import text as T
from .common import H, SALE_DAYS, official_regex_match, quantile_sampler, rng_for, tiki_round

N_LEAVES = 100
MIN_L1 = 20
URL_ID_START = 3_000_001
PLACEHOLDER = {"", "OEM", "No Brand"}
_BAD_AI_KEY = re.compile(r"Đánh giá|Hữu ích|Miễn phí|^\W|\d|^.{0,2}$|^[a-zà-ỹ]")


# ----------------------------------------------------------------------------- danh mục lá
def choose_leaves(seed):
    leaves = [x for x in seed["categories"]["leaves"] if "titles" in x and x["path"] and x["titles"]]
    by_l1 = {}
    for x in leaves:
        by_l1.setdefault(x["l1"], []).append(x)
    l1_order = [k for k, _ in seed["seed_summary"]["l1_share"] if k in by_l1]
    chosen, seen = [], set()
    for l1 in l1_order:                                     # mỗi L1 có >= 1 lá cho tới khi đủ MIN_L1
        if len({c["l1"] for c in chosen}) >= MIN_L1 + 2:
            break
        chosen.append(by_l1[l1][0])
        seen.add(by_l1[l1][0]["path"])
    for x in leaves:                                        # phần còn lại: lá đông nhất
        if len(chosen) >= N_LEAVES:
            break
        if x["path"] not in seen:
            chosen.append(x)
            seen.add(x["path"])
    return chosen


def allocate(total, weights):
    w = np.asarray(weights, float)
    raw = total * w / w.sum()
    out = np.floor(raw).astype(int)
    out[np.argsort(-(raw - out))[: total - out.sum()]] += 1
    return out


def l1_additional_info(seed, l1):
    ai = (seed["categories"]["l1"].get(l1) or {}).get("additional_info") or {}
    return {k: v for k, v in ai.items() if not _BAD_AI_KEY.search(k) and len(v) >= 2}


# ----------------------------------------------------------------------------- seller
def build_sellers(seed, l1_share, rng, n_synth=4100):
    real = [s for s in seed["sellers"] if s["name"]]
    names = [s["name"] for s in real]
    l1s = [[k for k, _ in s["l1"]] for s in real]
    # tỉ trọng THẬT của seller trong từng L1 (Tiki Trading: 67% sản phẩm của nó là sách) -> không chia đều
    l1w = [{k: c / max(s["n"], 1) for k, c in s["l1"]} for s in real]
    size = np.array([s["n"] for s in real], float)
    rate0 = [s["seller_rate"] for s in real]
    cnt0 = [s["seller_rate_cnt"] or 0 for s in real]
    # brand official store tổng hợp -> official khoảng 15% số seller
    l1_keys, l1_w = list(l1_share), np.array(list(l1_share.values()), float)
    synth = N.synth_seller_names(n_synth, names, rng)
    # Pareto cho phần đuôi, hiệu chỉnh tỉ trọng để Lorenz khớp seed (top 1% ~ 33%, top 10% ~ 75%)
    tail = rng.pareto(1.6, n_synth) + 1.0
    target1, target10 = seed["seed_summary"]["seller_top1_share"], seed["seed_summary"]["seller_top10_share"]
    # dò tau (tỉ trọng phần đuôi). Thị trường giả lập đông seller hơn seed ~4 lần nên top 1% (~57 seller) ôm trọn
    # các seller thật lớn nhất -> ~45% thay vì ~33% của seed, còn top 10% khớp.
    best = None
    # Đã thử gamma 0,5..1: gamma ~0,7 đưa top 1% về ~39% nhưng Tiki Trading tụt còn 3,7% sản phẩm (seed 11%).
    # Giữ gamma = 1 (Tiki là seller lớn nhất ~7%, top 10% ~75% đúng seed) ; top 1% cao hơn seed được ghi ở DATASET.md.
    for gamma in (1.0,):
        hs = size ** gamma
        for tau in np.linspace(0.05, 0.6, 56):
            s_all = np.concatenate([hs / hs.sum() * (1 - tau), tail / tail.sum() * tau])
            srt = np.sort(s_all)[::-1]
            k1, k10 = max(1, len(srt) // 100), max(1, len(srt) // 10)
            err = abs(srt[:k1].sum() - target1) + abs(srt[:k10].sum() - target10)
            if best is None or err < best[0]:
                best = (err, tau, gamma)
    _, tau, gamma = best
    size = size ** gamma
    w_real = size / size.sum() * (1 - tau)
    w_syn = tail / tail.sum() * tau
    sellers = []
    for i, nm in enumerate(names):
        sellers.append({"name": nm, "w": w_real[i], "l1": l1s[i] or [l1_keys[0]], "real": True,
                        "rate0": rate0[i], "cnt0": cnt0[i], "l1w": l1w[i]})
    for i, nm in enumerate(synth):
        k = int(rng.choice([1, 1, 2, 3]))
        ls = list(dict.fromkeys(l1_keys[j] for j in rng.choice(len(l1_keys), size=k, p=l1_w / l1_w.sum())))
        sellers.append({"name": nm, "w": w_syn[i], "l1": ls, "real": False, "rate0": None, "cnt0": None})
    for s in sellers:
        s["official"] = official_regex_match(s["name"])
    return sellers, tau


def add_official_stores(sellers, leaf_brand_pool, rng, target_share=0.15):
    """'<Brand> Official Store' cho brand thật của từng L1 tới khi official ~ target_share số seller."""
    have = {s["name"].lower() for s in sellers}
    need = int(target_share * len(sellers) / (1 - target_share)) - sum(s["official"] for s in sellers)
    cands = []
    for l1, brands in leaf_brand_pool.items():
        for b, c in brands:
            if b not in PLACEHOLDER and c >= 2:
                cands.append((c, l1, b))
    cands.sort(reverse=True)
    stores = {}
    for c, l1, b in cands:
        if need <= 0:
            break
        nm = f"{b} Official Store" if rng.random() < 0.7 else f"{b} Chính Hãng"
        if nm.lower() in have or (b, l1) in stores:
            continue
        have.add(nm.lower())
        stores[(b, l1)] = len(sellers)
        sellers.append({"name": nm, "w": 0.0, "l1": [l1], "real": False, "rate0": None, "cnt0": None,
                        "official": True, "brand": b})
        need -= 1
    return stores


def seller_attrs(sellers, rng):
    n = len(sellers)
    w = np.array([s["w"] for s in sellers])
    med = np.median(w[w > 0]) if (w > 0).any() else 1.0
    off = np.array([s["official"] for s in sellers])
    tiki = np.array([s["name"] == "Tiki Trading" for s in sellers])
    cnt0 = np.array([s["cnt0"] if s["cnt0"] is not None else np.nan for s in sellers], float)
    syn_cnt = np.round(np.clip(w / med, 0.05, None) * rng.lognormal(np.log(60), 1.1, n))
    syn_cnt[rng.random(n) < 0.04] = 0                      # 'Chưa có đánh giá'
    cnt0 = np.where(np.isnan(cnt0), syn_cnt, cnt0)
    r0 = np.array([s["rate0"] if s["rate0"] else np.nan for s in sellers], float)
    r0 = np.where(np.isnan(r0), np.clip(5.0 - rng.gamma(1.4, 0.18, n), 3.2, 5.0), r0)
    risky = (rng.random(n) < 0.03) & ~off & (cnt0 > 50)
    fake_prone = (rng.random(n) < 0.12) & ~off & ~tiki
    return {
        "official": off, "tiki": tiki, "cnt0": cnt0.astype(np.int64), "rate0": r0, "risky": risky,
        "drift": np.where(risky, -rng.uniform(0.3, 0.8, n), rng.normal(0, 0.04, n)),
        "growth": rng.uniform(0.0015, 0.005, n),            # lượt đánh giá mới / ngày / lượt hiện có
        "reprice_per_day": np.where(off | tiki, 1 / 30, rng.gamma(2.0, 1 / 40, n)),
        "fake_p": np.where(fake_prone, 0.55, 0.015),
        "sale_p": np.where(tiki, 0.8, np.where(off, 0.72, rng.beta(5, 4, n))),
        "size_z": np.log(np.clip(w / med, 1e-3, None)),
    }


def seller_series(attrs, lam, seed, flat=False):
    """Chuỗi theo giờ của mỗi seller: số lượt đánh giá (int64) và điểm x10 (int16). Mọi sản phẩm của seller
    cùng thời điểm thấy cùng giá trị. lam = hệ số 'độ biến động' được hiệu chỉnh để ~50% cặp không đổi."""
    rng = rng_for(seed, "seller_series")
    n = len(attrs["cnt0"])
    base = attrs["cnt0"].astype(float)
    rate_h = lam * (attrs["growth"] * np.maximum(base, 5) + 0.3) / 24.0
    inc = rng.poisson(np.repeat(rate_h[:, None], H, axis=1)).astype(np.int32) if not flat else np.zeros((n, H), np.int32)
    cnt = attrs["cnt0"][:, None].astype(np.int64) + np.cumsum(inc, axis=1, dtype=np.int64)
    del inc
    t = np.arange(H)[None, :] / H
    walk = np.cumsum(rng.normal(0, 0.004, (n, H)), axis=1)
    r = np.clip(attrs["rate0"][:, None] + attrs["drift"][:, None] * t + walk, 1.0, 5.0)
    r10 = np.round(r * 10).astype(np.int16)
    r10[cnt == 0] = 0
    return cnt, r10


# ----------------------------------------------------------------------------- sản phẩm
def _calib_sales(prof, z, age, rng):
    """Tìm (a, b) để S0 = Poisson(exp(a + b z) * age) khớp tỉ lệ sold = 0 và p90 của lá."""
    zero_t = prof.get("sold_zero_share", 0.49)
    p90_t = max(float((prof.get("sold_q") or {}).get("0.9") or 30), 2.0)
    best = None
    for b in (1.6, 2.0, 2.4, 2.8):
        for a in np.linspace(-12, -1, 45):
            lam = np.exp(a + b * z) * age
            s = rng.poisson(np.minimum(lam, 1e7))
            err = abs((s == 0).mean() - zero_t) * 4 + abs(np.log1p(np.quantile(s, 0.9)) - np.log1p(p90_t))
            if best is None or err < best[0]:
                best = (err, a, b)
    return best[1], best[2]


def build(seed, scale, SEED):
    rng = rng_for(SEED, "catalog")
    n_prod = int(round(150_000 * scale))
    leaves = choose_leaves(seed)
    leaf_n = allocate(n_prod, [x["n"] ** 0.85 for x in leaves])
    l1_share = {}
    for x, k in zip(leaves, leaf_n):
        l1_share[x["l1"]] = l1_share.get(x["l1"], 0) + k
    leaf_brand_pool = {}
    for x in leaves:
        leaf_brand_pool.setdefault(x["l1"], []).extend(x["brands"])

    sellers, tau = build_sellers(seed, l1_share, rng)
    official_store = add_official_stores(sellers, leaf_brand_pool, rng)
    # biến thể tài khoản seller (2%): tài khoản thứ hai cùng chủ, tên gần giống -> đáp án cho ER seller
    twins = {}
    for i in rng.choice(len(sellers), size=int(0.02 * len(sellers)), replace=False):
        s = sellers[int(i)]
        v = N.name_variant(s["name"], rng)
        if v != s["name"] and all(v != t["name"] for t in sellers[-50:]):
            twins[len(sellers)] = int(i)
            sellers.append({**s, "name": v, "w": s["w"] * 0.15 + 1e-6, "real": False, "twin_of": int(i)})
    sa = seller_attrs(sellers, rng)

    # brand chuẩn của toàn bộ dữ liệu: brand thật của seed + biến thể chính tả
    seed_groups = seed["seed_summary"]["brand_groups_multi_spelling"]
    canon_of = {}
    brand_n = {b["name"]: b["n"] for b in seed["brands"]}
    for g in seed_groups:
        c = max(g, key=lambda b: brand_n.get(b, 0))
        for b in g:
            canon_of[b] = c
    brand_origin = {b["name"]: b["origin"] for b in seed["brands"]}
    bad_brands = {b["name"] for b in seed["brands"] if b["name"] not in PLACEHOLDER and rng.random() < 0.06}

    P = {k: [] for k in ("url_id", "leaf", "l1", "brand", "brand_display", "seller", "title", "description",
                         "ainfo", "origin", "made_in", "warranty", "list_price", "base_disc", "price_style",
                         "launch_h", "delist_h", "z", "u", "rate_day", "rating_p", "S0", "R0", "p_five", "p_bad",
                         "rising", "fake", "sale_part", "elasticity", "scd_title_h", "title2", "scd_warranty_h",
                         "warranty2", "scd_leaf_h", "leaf2", "reprice_day")}
    url = URL_ID_START
    leaf_of_l1 = {}
    for li, x in enumerate(leaves):
        leaf_of_l1.setdefault(x["l1"], []).append(li)
    eligible = {}
    for si, s in enumerate(sellers):
        for l1 in s["l1"]:
            eligible.setdefault(l1, []).append(si)

    for li, (x, k) in enumerate(zip(leaves, leaf_n)):
        if k == 0:
            continue
        r = rng_for(SEED, "leaf", li)
        l1 = x["l1"]
        bnames = [b for b, _ in x["brands"]]
        bw = np.array([c for _, c in x["brands"]], float) ** 0.9
        b_idx = r.choice(len(bnames), size=k, p=bw / bw.sum())
        el = eligible.get(l1) or list(range(len(sellers)))
        ew = np.array([max(sellers[i]["w"], 1e-7) * sellers[i].get("l1w", {}).get(l1, 1 / len(sellers[i]["l1"]))
                       for i in el])
        s_idx = np.array(el)[r.choice(len(el), size=k, p=ew / ew.sum())]
        # giá bán thường ngày theo phân vị thật của lá
        sell0 = quantile_sampler(x["sell_price_q"], r, k, lo=8000)
        has_disc = r.random(k) < x.get("discount_share", 0.3)
        dh = x.get("discount_hist") or [[10, 1]]
        dvals, dw = np.array([d for d, _ in dh], float), np.array([c for _, c in dh], float)
        disc = np.where(has_disc, dvals[r.choice(len(dvals), size=k, p=dw / dw.sum())], 0.0)
        disc = np.clip(disc, 0, 70)
        style = np.where(l1 == "Nhà Sách Tiki", 2, r.choice([0, 0, 0, 1, 2], size=k))
        # seller lớn / official bán tốt hơn, nhưng có giới hạn: size_z của Tiki Trading ~7 -> kẹp ở 3
        z = r.normal(0, 1, k) + 0.10 * np.clip(sa["size_z"][s_idx], -2, 3) + 0.25 * sa["official"][s_idx] \
            - 0.25 * np.log(sell0 / np.median(sell0))
        existing = r.random(k) < 0.90
        age = np.where(existing, np.clip(r.lognormal(np.log(700), 0.8, k), 10, 3000), 0.0)
        a, b = _calib_sales(x, z[existing] if existing.any() else z, np.maximum(age[existing], 1) if existing.any() else np.ones(k), r)
        rate_day = np.exp(a + b * z)
        S0 = np.where(existing, r.poisson(np.minimum(rate_day * np.maximum(age, 1), 1e8)), 0)
        # xác suất 1 lượt mua để lại đánh giá: Beta, trung bình hiệu chỉnh theo tỉ lệ 'có đánh giá' của lá
        rated_t = x.get("rated_share", 0.3)
        lo_m, hi_m = 0.001, 0.9
        conc = 2.5
        for _ in range(22):
            m = (lo_m + hi_m) / 2
            rp = r.beta(m * conc, (1 - m) * conc, k)
            rr = (r.binomial(S0, rp) > 0)[existing].mean() if existing.any() else 0
            lo_m, hi_m = (m, hi_m) if rr < rated_t else (lo_m, m)
        rating_p = r.beta(m * conc, (1 - m) * conc, k)
        R0 = r.binomial(S0, rating_p)
        launch_h = np.where(existing, -(age * 24).astype(int), 0)
        new = ~existing
        # sản phẩm mới: 60% rải đều, 40% dồn 2 tuần trước 11.11
        lh = np.where(r.random(k) < 0.6, r.integers(0, H - 72, k),
                      r.integers((SALE_DAYS["11.11"] - 14) * 24, SALE_DAYS["11.11"] * 24, k))
        launch_h = np.where(new, lh, launch_h)
        delist = r.random(k) < 0.02
        delist_h = np.where(delist, r.integers(240, H - 120, k), H)
        delist_h = np.maximum(delist_h, launch_h + 72)
        p_five = r.beta(6.0, 1.45, k)
        p_bad = r.beta(1.0, 28.0, k)
        for j in range(k):
            bn = bnames[b_idx[j]]
            canon = canon_of.get(bn, bn)
            P["url_id"].append(url)
            url += 1
            P["leaf"].append(li)
            P["l1"].append(l1)
            P["brand"].append(canon)
            disp = canon
            if canon not in PLACEHOLDER and r.random() < 0.05:
                grp = [g for g in seed_groups if canon in g]
                disp = (grp[0][r.integers(len(grp[0]))] if grp else N.name_variant(canon, r))
            P["brand_display"].append(disp)
            si = int(s_idx[j])
            # 10% listing của brand có store official chuyển sang store đó: official (kể cả Tiki Trading) ~20% sản phẩm như seed
            if (canon, l1) in official_store and r.random() < 0.10:
                si = official_store[(canon, l1)]
            P["seller"].append(si)
            P["p_bad"].append(float(p_bad[j] * (4.0 if canon in bad_brands else 1.0)))
        P["z"].extend(z.tolist())
        P["rate_day"].extend(rate_day.tolist())
        P["rating_p"].extend(rating_p.tolist())
        P["S0"].extend(S0.tolist())
        P["R0"].extend(R0.tolist())
        P["p_five"].extend(p_five.tolist())
        P["launch_h"].extend(launch_h.tolist())
        P["delist_h"].extend(delist_h.tolist())
        P["base_disc"].extend(disc.tolist())
        P["price_style"].extend(style.tolist())
        lp = [tiki_round(s0 / (1 - d / 100.0), st) for s0, d, st in zip(sell0, disc, style)]
        P["list_price"].extend(lp)
        P["elasticity"].extend(r.uniform(0.8, 2.0, k).tolist())
        P["rising"].extend((r.random(k) < 0.05).tolist())
        P["reprice_day"].extend((sa["reprice_per_day"][s_idx] * r.uniform(0.5, 1.5, k)).tolist())

    n = len(P["url_id"])
    for key in ("z", "rate_day", "rating_p", "S0", "R0", "p_five", "p_bad", "launch_h", "delist_h", "base_disc",
                "price_style", "list_price", "elasticity", "rising", "reprice_day", "seller", "leaf"):
        P[key] = np.array(P[key])
    P["u"] = np.argsort(np.argsort(P["z"])) / max(n - 1, 1)           # phân vị độ phổ biến
    sel = P["seller"]
    P["fake"] = rng.random(n) < sa["fake_p"][sel]
    P["sale_part"] = rng.random((n, len(SALE_DAYS))) < sa["sale_p"][sel][:, None]
    P["sale_part"] |= P["fake"][:, None] & (rng.random((n, len(SALE_DAYS))) < 0.8)

    # thuộc tính văn bản + xuất xứ / bảo hành
    for i in range(n):
        x = leaves[P["leaf"][i]]
        r = rng_for(SEED, "text", int(P["url_id"][i]))
        b = P["brand_display"][i]
        title = T.make_title(x["titles"], b, [bb for bb, _ in x["brands"]], r)
        P["title"].append(title)
        pairs = T.additional_pairs(l1_additional_info(seed, x["l1"]), b, r)
        P["ainfo"].append(T.ainfo_list(pairs) or None)
        P["description"].append(None if r.random() < 0.03 else T.make_description(title, pairs, r))
        orig = brand_origin.get(P["brand"][i]) or x.get("origin") or [["", 1]]
        if not orig or (len(orig) == 1 and orig[0][0] == ""):
            orig = x.get("origin") or [["", 1]]
        ow = np.array([c for _, c in orig], float)
        P["origin"].append(orig[r.choice(len(orig), p=ow / ow.sum())][0])
        mi = x.get("made_in") or [["", 1]]
        mw = np.array([c for _, c in mi], float)
        P["made_in"].append(mi[r.choice(len(mi), p=mw / mw.sum())][0])
        wa = x.get("warranty") or [["", 1]]
        ww = np.array([c for _, c in wa], float)
        P["warranty"].append(wa[r.choice(len(wa), p=ww / ww.sum())][0])
        # SCD2: đổi tên 3%, đổi bảo hành 1%, đổi danh mục 0,5% (sang lá khác cùng L1)
        lo_h = max(int(P["launch_h"][i]), 0) + 48
        hi_h = int(min(P["delist_h"][i], H)) - 48
        ok = hi_h > lo_h
        if ok and r.random() < 0.03:
            P["scd_title_h"].append(int(r.integers(lo_h, hi_h)))
            P["title2"].append(T.make_title(x["titles"], b, [bb for bb, _ in x["brands"]], r))
        else:
            P["scd_title_h"].append(-1)
            P["title2"].append(None)
        if ok and r.random() < 0.01:
            P["scd_warranty_h"].append(int(r.integers(lo_h, hi_h)))
            P["warranty2"].append({"": "Có", "Không": "Có", "Có": "Không"}.get(P["warranty"][-1], "Có"))
        else:
            P["scd_warranty_h"].append(-1)
            P["warranty2"].append(None)
        sib = [j for j in leaf_of_l1[x["l1"]] if j != P["leaf"][i]]
        if ok and sib and r.random() < 0.005:
            P["scd_leaf_h"].append(int(r.integers(lo_h, hi_h)))
            P["leaf2"].append(int(sib[r.integers(len(sib))]))
        else:
            P["scd_leaf_h"].append(-1)
            P["leaf2"].append(-1)
    # 2% tên trùng hệt: cùng 1 mặt hàng do nhiều seller bán
    for i in rng.choice(n, size=int(0.02 * n), replace=False):
        same_leaf = np.flatnonzero(P["leaf"] == P["leaf"][i])
        j = int(same_leaf[rng.integers(len(same_leaf))])
        if j != i:
            P["title"][i] = P["title"][j]
    for key in ("scd_title_h", "scd_warranty_h", "scd_leaf_h", "leaf2"):
        P[key] = np.array(P[key])
    return {"leaves": [{"path": x["path"], "l1": x["l1"]} for x in leaves], "leaf_n": leaf_n.tolist(),
            "sellers": sellers, "seller_attrs": sa, "twins": twins, "products": P, "tau": float(tau),
            "official_store_n": len(official_store)}
