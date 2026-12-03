"""
Trích HỒ SƠ THỐNG KÊ từ dữ liệu Tiki thật trong z_kafka-data/ (Kafka log dir, chỉ đọc) -> benchmark/dataset/seed/.

Đầu vào: stdout của `kafka-dump-log.sh --print-data-log` (file của product_data_changes trước, user_review sau).
Chỉ dùng thư viện chuẩn Python, để chạy được ngay trong image apache/kafka (Alpine + `apk add python3`):

    bash benchmark/dataset/run_extract_seed.sh        # chạy tách rời, log ở seed/extract.log

Quy tắc:
  * chỉ dùng snapshot HỢP LỆ (có title, urlId là số). 66% message của seed là trang trống (crawler hỏng từ ~09/11);
  * số của 2 phiên bản crawler (float cũ / chuỗi mới) được đưa về cùng dạng trước khi so "không đổi";
  * thống kê sản phẩm lấy theo snapshot hợp lệ CUỐI CÙNG của sản phẩm;
  * review: KHÔNG lưu tên người dùng; chỉ lưu tần suất từng token họ / đệm / tên (>= 2 lần) và tên tài khoản mặc định.
    Bình luận được ẩn danh (bỏ câu có số điện thoại, email, URL, @, zalo/facebook) và cắt <= 220 ký tự.
"""
import collections as C
import json
import os
import random
import re
import sys
import unicodedata

OUT = sys.argv[1] if len(sys.argv) > 1 else "seed"
os.makedirs(OUT, exist_ok=True)
RNG = random.Random(20261128)
LINE = re.compile(r"^\| offset: (\d+) CreateTime: (\d+) .*? key: (\S+) payload: (.*)$")
FIELDS = ["title", "brand", "price", "discount", "sellPrice", "sold", "productRate", "productRateCount",
          "categoryTree", "brandOrigin", "madeIn", "warranty", "seller", "sellerRate", "sellerRateCount"]
TOP_LEAVES_FULL = 220          # số danh mục lá được lưu hồ sơ đầy đủ
TITLES_PER_LEAF = 150


# ----------------------------------------------------------------------------- chuẩn hoá số
def count_num(v):
    """'56' / 56 / '1k' / '(9.9k+ đánh giá)' / '(5.6tr+ đánh giá)' / '3 đánh giá' -> số ; None/'' -> None"""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = re.sub(r"\s+", "", str(v).lower())
    for suf, f in (("tr", 1e6), ("(?:k|nghìn|ngàn)", 1e3)):
        m = re.search(r"(\d+(?:[.,]\d+)?)" + suf, s)
        if m:
            return round(float(m.group(1).replace(",", ".")) * f)
    d = re.sub(r"[^0-9]", "", s)
    return float(d) if d else None


def money(v):
    if v is None or v == "" or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) or None
    d = re.sub(r"[^0-9]", "", str(v))
    return float(d) if d else None


def pct(v):
    if v is None or v == "":
        return 0.0
    if isinstance(v, (int, float)):
        return abs(float(v))
    m = re.search(r"(\d+(?:[.,]\d+)?)", str(v))
    return abs(float(m.group(1).replace(",", "."))) if m else 0.0


def rate(v):
    try:
        x = float(str(v).replace(",", "."))
        return x if 0 < x <= 5 else None
    except (TypeError, ValueError):
        return None


def txt(v):
    return (v or "").strip() if isinstance(v, str) else ("" if v is None else str(v))


def norm_key(s):
    s = unicodedata.normalize("NFD", (s or "").lower().replace("đ", "d"))
    s = "".join(ch for ch in s if unicodedata.category(ch) != "Mn")
    s = re.sub(r"\b(official stores?|flagship store|official|chinh hang)\b", " ", s)
    return re.sub(r"[^a-z0-9一-鿿]", "", s)


def q(vals, ps=(0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99)):
    v = sorted(vals)
    return {str(p): (v[int(p * (len(v) - 1))] if v else None) for p in ps}


def top(counter, n):
    return [[k, c] for k, c in counter.most_common(n)]


def shape(v):
    return re.sub(r"\d+", "N", str(v))[:48]


# ----------------------------------------------------------------------------- trạng thái
latest, prev_sig, first_obs, n_valid = {}, {}, {}, C.Counter()
pairs = same = 0
fchg = C.Counter()
gaps_h, price_rel, sold_rate = [], [], []
sold_shape, sold_k_vals, sold_int_max = C.Counter(), C.Counter(), 0
src_shape, sr_shape = C.Counter(), C.Counter()
msg_total = msg_valid = 0
ainfo_keys = C.defaultdict(C.Counter)            # L1 -> key
ainfo_vals = C.defaultdict(C.Counter)            # (L1, key) -> value
ainfo_cnt = C.defaultdict(list)                  # L1 -> số cặp hợp lệ / sản phẩm
desc_len = []
seen_ai = set()

rv_total = 0
rv_per_product = C.Counter()
stars, stars_l1 = C.Counter(), C.defaultdict(C.Counter)
status_by_star = C.Counter()
cmt_empty_by_star, cmt_total_by_star = C.Counter(), C.Counter()
cmt_len = []
corpus = C.defaultdict(list)                     # "L1|star" -> comments
corpus_seen = set()
props_keys = C.defaultdict(C.Counter)
props_vals = C.defaultdict(C.Counter)
props_n = C.Counter()
fam, mid, giv = C.Counter(), C.Counter(), C.Counter()
name_style = C.Counter()
placeholders = C.Counter()
joined_shape, rate_shape, use_shape = C.Counter(), C.Counter(), C.Counter()
written, thanked = [], []
img_by_l1, img_n = C.defaultdict(C.Counter), C.Counter()
misaligned = 0
users = C.Counter()
PLACEHOLDER = re.compile(r"^(tài khoản (zalo|facebook|google|apple)|apple user|khách hàng|người dùng tiki|tiki user)",
                         re.I)
UNSAFE = re.compile(r"(\d[\d .-]{7,}\d|@|https?://|www\.|\.com|zalo|facebook|fb\.|inbox|sđt|sdt)", re.I)


def handle_product(ct, r):
    global pairs, same, msg_valid, sold_int_max
    u = r.get("urlId")
    if not isinstance(u, int) or not r.get("title"):
        return
    msg_valid += 1
    n_valid[u] += 1
    sold = r.get("sold")
    sold_shape[type(sold).__name__ + ":" + shape(sold)] += 1
    if isinstance(sold, str) and "k" in sold.lower():
        sold_k_vals[sold] += 1
    elif count_num(sold) is not None:
        sold_int_max = max(sold_int_max, int(count_num(sold)))
    src_shape[re.sub(r"\d+(\.\d+)?", "N", str(r.get("sellerRateCount")))] += 1
    sr_shape[shape(r.get("sellerRate"))] += 1
    sp = money(r.get("sellPrice"))
    sig = (txt(r.get("title")), txt(r.get("brand")), money(r.get("price")), pct(r.get("discount")), sp,
           count_num(sold) or 0, rate(r.get("productRate")), count_num(r.get("productRateCount")) or 0,
           txt(r.get("categoryTree")), txt(r.get("brandOrigin")), txt(r.get("madeIn")), txt(r.get("warranty")),
           txt(r.get("seller")), rate(r.get("sellerRate")), count_num(r.get("sellerRateCount")) or 0)
    if u in prev_sig:
        p, pct_ = prev_sig[u]
        pairs += 1
        same += p == sig
        for i, f in enumerate(FIELDS):
            if p[i] != sig[i]:
                fchg[f] += 1
        gaps_h.append(round((ct - pct_) / 3.6e6, 2))
        if p[4] and sp and p[4] != sp:
            price_rel.append(round(sp / p[4] - 1, 4))
    else:
        first_obs[u] = (ct, count_num(sold) or 0, count_num(r.get("productRateCount")) or 0)
    prev_sig[u] = (sig, ct)
    latest[u] = {"ct": ct, "title": sig[0], "brand": sig[1], "price": sig[2], "discount": sig[3], "sellPrice": sp,
                 "sold": sig[5], "sold_raw": sold, "rate": sig[6], "rate_cnt": sig[7], "cat": sig[8],
                 "origin": sig[9], "made_in": sig[10], "warranty": sig[11], "seller": sig[12],
                 "seller_rate": sig[13], "seller_rate_cnt": sig[14], "seller_rate_cnt_raw": r.get("sellerRateCount")}
    if u not in seen_ai:                                       # thuộc tính phụ: 1 lần / sản phẩm
        seen_ai.add(u)
        l1 = sig[8].split(" > ")[0]
        d = r.get("description")
        desc_len.append(len(d) if isinstance(d, str) else 0)
        good = 0
        for item in r.get("additionalInfo") or []:
            m = re.match(r"^key_(.{2,40}): value_(.{1,60})$", item if isinstance(item, str) else "")
            if (m and m.group(2) not in ("None", "") and not re.search(r"\d{4,}|₫|Xem thêm", m.group(1))
                    and "₫" not in m.group(2) and not re.search(r"Hữu ích|Miễn phí|Giao|Đổi trả|Xem|Mua|Chat", m.group(1))):
                good += 1
                ainfo_keys[l1][m.group(1)] += 1
                ainfo_vals[l1 + "|" + m.group(1)][m.group(2)] += 1
        ainfo_cnt[l1].append(good)


def handle_review(r, key):
    global rv_total, misaligned
    try:
        u = int(str(r.get("url_id", key)).strip('"'))
    except ValueError:
        return
    rv_total += 1
    rv_per_product[u] += 1
    l1 = (latest.get(u) or {}).get("cat", "").split(" > ")[0] or "?"
    try:
        st = int(r.get("star_score"))
    except (TypeError, ValueError):
        st = 0
    stars[st] += 1
    stars_l1[l1][st] += 1
    status_by_star[f"{st}|{txt(r.get('status'))}"] += 1
    cm = txt(r.get("comment"))
    cmt_total_by_star[st] += 1
    if not cm:
        cmt_empty_by_star[st] += 1
    else:
        cmt_len.append(len(cm))
        one = re.sub(r"\s+", " ", cm)
        if 3 <= len(one) <= 220 and not UNSAFE.search(one) and one.lower() not in corpus_seen:
            corpus_seen.add(one.lower())
            cell = corpus[f"{l1}|{st}"]
            if len(cell) < 150:
                cell.append(one)
    props = r.get("prod_properties") or []
    props = props if isinstance(props, list) else []
    props_n[len(props)] += 1
    for pr in props:
        if isinstance(pr, str) and ":" in pr:
            k, v = pr.split(":", 1)
            props_keys[l1][k.strip()] += 1
            props_vals[l1 + "|" + k.strip()][v.strip()[:40]] += 1
    name = txt(r.get("user_name"))
    users[name] += 1
    if PLACEHOLDER.match(name):
        placeholders[name] += 1
        name_style["placeholder"] += 1
    else:
        toks = name.split()
        plain = unicodedata.normalize("NFD", name)
        has_acc = any(unicodedata.category(ch) == "Mn" for ch in plain) or "đ" in name.lower()
        style = ("empty" if not toks else "one_token" if len(toks) == 1 else
                 "digits" if re.search(r"\d", name) else "lower" if name == name.lower() else
                 "upper" if name == name.upper() else "accented" if has_acc else "no_accent")
        name_style[style] += 1
        if 2 <= len(toks) <= 4 and all(t.isalpha() for t in toks):
            fam[toks[0].capitalize()] += 1
            giv[toks[-1].capitalize()] += 1
            for t in toks[1:-1]:
                mid[t.capitalize()] += 1
    joined_shape[shape(txt(r.get("joined_duration")))] += 1
    rt, ut = txt(r.get("rate_time")), txt(r.get("use_time"))
    rate_shape[shape(rt)] += 1
    use_shape[shape(ut)] += 1
    if rt and not rt.startswith("Đánh giá vào"):
        misaligned += 1
    for k, dst in (("Đã viết", written), ("Đã nhận", thanked)):
        n = count_num(r.get(k))
        if n is not None:
            dst.append(n)
    imgs = r.get("images_urls") or []
    img_n[len(imgs) if isinstance(imgs, list) else 0] += 1
    img_by_l1[l1]["with" if imgs else "without"] += 1


# ----------------------------------------------------------------------------- đọc stdin
topic = None
for raw in sys.stdin.buffer:
    line = raw.decode("utf-8", "replace").rstrip("\n")
    if line.startswith("Dumping "):
        topic = "review" if "user_review" in line else "product"
        continue
    m = LINE.match(line)
    if not m:
        continue
    _, ct, key, pl = m.groups()
    try:
        obj = json.loads(pl)
    except ValueError:
        continue
    for rec in (obj if isinstance(obj, list) else [obj]):
        if not isinstance(rec, dict):
            continue
        msg_total += topic == "product"
        if topic == "product":
            handle_product(int(ct), rec)
        else:
            handle_review(rec, key)

# ----------------------------------------------------------------------------- tốc độ bán (sản phẩm có >= 2 ngày quan sát)
for u, (ct0, s0, rc0) in first_obs.items():
    L = latest[u]
    days = (L["ct"] - ct0) / 8.64e7
    if days >= 2 and not (isinstance(L["sold_raw"], str) and "k" in L["sold_raw"].lower()) and L["sold"] >= s0:
        sold_rate.append([round(s0), round((L["sold"] - s0) / days, 4), round((L["rate_cnt"] - rc0) / days, 4)])

# ----------------------------------------------------------------------------- tổng hợp sản phẩm
L = list(latest.values())
n = len(L)
leaf = C.Counter(x["cat"] for x in L)
l1c = C.Counter(x["cat"].split(" > ")[0] for x in L)
by_leaf = C.defaultdict(list)
for x in L:
    by_leaf[x["cat"]].append(x)


def profile(rows):
    sp = [x["sellPrice"] for x in rows if x["sellPrice"]]
    disc = [round(x["discount"]) for x in rows]
    sold = [x["sold"] for x in rows]
    rated = [x for x in rows if x["rate_cnt"] > 0]
    ratio = [x["rate_cnt"] / x["sold"] for x in rows if x["sold"] > 0]
    return {
        "n": len(rows),
        "sell_price_q": q(sp),
        "discount_share": round(sum(1 for d in disc if d > 0) / max(len(rows), 1), 4),
        "discount_hist": top(C.Counter(d for d in disc if d > 0), 40),
        "sold_zero_share": round(sum(1 for s in sold if s == 0) / max(len(rows), 1), 4),
        "sold_q": q(sold),
        "rated_share": round(len(rated) / max(len(rows), 1), 4),
        "rate_hist": top(C.Counter(x["rate"] for x in rated if x["rate"]), 30),
        "rate_cnt_q": q([x["rate_cnt"] for x in rated]),
        "rate_cnt_over_sold_q": q(ratio),
        "brands": top(C.Counter(x["brand"] for x in rows), 80),
        "sellers": top(C.Counter(x["seller"] for x in rows), 80),
        "origin": top(C.Counter(x["origin"] for x in rows), 10),
        "made_in": top(C.Counter(x["made_in"] for x in rows), 10),
        "warranty": top(C.Counter(x["warranty"] for x in rows), 5),
    }


leaves = []
top3_per_l1 = set()
for l1 in l1c:
    top3_per_l1.update(p for p, c in [(p, c) for p, c in leaf.most_common() if p.split(" > ")[0] == l1][:3] if c >= 5)
for path, cnt in leaf.most_common():
    item = {"path": path, "l1": path.split(" > ")[0], "depth": len(path.split(" > ")) if path else 0, "n": cnt}
    if path and (len(leaves) < TOP_LEAVES_FULL or path in top3_per_l1):
        rows = by_leaf[path]
        item.update(profile(rows))
        titles = sorted({x["title"] for x in rows})
        RNG.shuffle(titles)
        item["titles"] = titles[:TITLES_PER_LEAF]
    leaves.append(item)

l1_profiles = {}
for l1 in l1c:
    rows = [x for x in L if x["cat"].split(" > ")[0] == l1]
    p = profile(rows)
    keys = ainfo_keys.get(l1, C.Counter())
    p["additional_info"] = {k: top(ainfo_vals[l1 + "|" + k], 12) for k, _ in keys.most_common(25)}
    p["additional_info_pairs_q"] = q(ainfo_cnt.get(l1, [0]))
    l1_profiles[l1] = p

brand_c = C.Counter(x["brand"] for x in L)
groups = C.defaultdict(set)
for b in brand_c:
    if b:
        groups[norm_key(b)].add(b)
brand_origin = C.defaultdict(C.Counter)
for x in L:
    brand_origin[x["brand"]][x["origin"]] += 1
brands = [{"name": b, "n": c, "origin": top(brand_origin[b], 3)} for b, c in brand_c.most_common()]

seller_rows = C.defaultdict(list)
for x in L:
    seller_rows[x["seller"]].append(x)
sellers = []
for s, rows in sorted(seller_rows.items(), key=lambda kv: -len(kv[1])):
    last = max(rows, key=lambda x: x["ct"])
    sellers.append({"name": s, "n": len(rows), "l1": top(C.Counter(x["cat"].split(" > ")[0] for x in rows), 4),
                    "seller_rate": last["seller_rate"], "seller_rate_cnt": last["seller_rate_cnt"],
                    "seller_rate_cnt_raw": last["seller_rate_cnt_raw"]})
sizes = sorted((len(v) for k, v in seller_rows.items() if k), reverse=True)
tot = sum(sizes)


def share(p):
    k = max(1, int(len(sizes) * p))
    return round(sum(sizes[:k]) / tot, 4)


summary = {
    "product_messages": msg_total, "valid_snapshots": msg_valid, "valid_share": round(msg_valid / max(msg_total, 1), 4),
    "products_valid": n, "products_ge2": sum(1 for v in n_valid.values() if v >= 2),
    "valid_pairs": pairs, "unchanged_share": round(same / max(pairs, 1), 4),
    "field_change_rate": {f: round(c / max(pairs, 1), 4) for f, c in fchg.most_common()},
    "crawl_gap_hours_q": q(gaps_h),
    "price_change_rel_q": q(price_rel), "price_change_up_share": round(sum(1 for x in price_rel if x > 0) / max(len(price_rel), 1), 4),
    "sold_shape": top(sold_shape, 10), "sold_k_values": top(sold_k_vals, 40), "sold_int_max": sold_int_max,
    "seller_rate_shape": top(sr_shape, 8), "seller_rate_cnt_shape": top(src_shape, 12),
    "leaf_categories": len(leaf), "l1_categories": len(l1c), "l1_share": [[k, round(c / n, 4)] for k, c in l1c.most_common()],
    "brands": len(brand_c), "brand_groups_multi_spelling": [sorted(v) for v in groups.values() if len(v) > 1],
    "brand_placeholder_share": round(sum(brand_c[b] for b in ("", "OEM", "No Brand")) / n, 4),
    "sellers": len(seller_rows), "seller_top1_share": share(0.01), "seller_top10_share": share(0.10),
    "seller_top20_share": share(0.20), "seller_empty_share": round(len(seller_rows.get("", [])) / n, 4),
    "description_len_q": q(desc_len), "description_empty_share": round(sum(1 for d in desc_len if d == 0) / max(len(desc_len), 1), 4),
    "overall": profile(L),
    "reviews": rv_total, "review_products": len(rv_per_product), "reviews_per_product_q": q(list(rv_per_product.values())),
    "review_max_per_product": max(rv_per_product.values() or [0]), "review_users_distinct": len(users),
}
reviews = {
    "stars": top(stars, 6), "stars_by_l1": {k: top(v, 6) for k, v in stars_l1.items()},
    "status_by_star": top(status_by_star, 20),
    "comment_empty_by_star": {str(s): round(cmt_empty_by_star[s] / cmt_total_by_star[s], 4) for s in cmt_total_by_star},
    "comment_len_q": q(cmt_len),
    "prod_properties_n": top(props_n, 8),
    "prod_properties": {l1: {k: top(props_vals[l1 + "|" + k], 25) for k, _ in c.most_common(8)} for l1, c in props_keys.items()},
    "name_style": top(name_style, 10), "placeholder_names": top(placeholders, 20),
    "family_tokens": [[k, c] for k, c in fam.most_common() if c >= 2],
    "middle_tokens": [[k, c] for k, c in mid.most_common() if c >= 2],
    "given_tokens": [[k, c] for k, c in giv.most_common() if c >= 2],
    "joined_shape": top(joined_shape, 20), "rate_time_shape": top(rate_shape, 30), "use_time_shape": top(use_shape, 30),
    "misaligned_rate_time_share": round(misaligned / max(rv_total, 1), 4),
    "written_q": q(written), "thanked_q": q(thanked),
    "images_n": top(img_n, 8), "images_by_l1": {k: dict(v) for k, v in img_by_l1.items()},
    "reviews_per_user_q": q(list(users.values())),
}


def dump(name, obj):
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


dump("seed_summary.json", summary)
dump("categories.json", {"leaves": leaves, "l1": l1_profiles})
dump("brands.json", brands)
dump("sellers.json", sellers)
dump("dynamics.json", {"sold_rate_per_day": sold_rate, "price_change_rel": price_rel[:20000],
                       "crawl_gap_hours": gaps_h[:20000]})
dump("reviews.json", reviews)
dump("comments.json", corpus)
print(json.dumps({k: summary[k] for k in ("product_messages", "valid_snapshots", "products_valid", "unchanged_share",
                                          "leaf_categories", "brands", "sellers", "seller_top1_share",
                                          "seller_top10_share", "reviews", "review_products")}, ensure_ascii=False))
