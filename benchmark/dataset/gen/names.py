"""Tên người review, tên seller tổng hợp, biến thể tên brand / seller (nhiễu thực thể có đáp án)."""
import re

import numpy as np

from .common import strip_accents

# ----------------------------------------------------------------------------- người dùng
_STYLE_DEFAULT = {"accented": 8579, "no_accent": 3919, "upper": 336, "one_token": 113, "placeholder": 108,
                  "lower": 3, "digits": 1}


def _tok(pairs, accented):
    """accented=True: mọi token (tên có dấu vẫn chứa 'Anh', 'Minh'...) ; False: chỉ token không dấu."""
    toks = [(t, c) for t, c in pairs if accented or strip_accents(t) == t]
    names = [t for t, _ in toks]
    w = np.array([c for _, c in toks], dtype=float)
    return names, w / w.sum()


def make_users(seed_reviews, n_users, rng):
    """-> dict mảng: name, join_days (số ngày tham gia trước T0), written, thanked, weight (Zipf)."""
    fam_a, wfa = _tok(seed_reviews["family_tokens"], True)
    mid_a, wma = _tok(seed_reviews["middle_tokens"], True)
    giv_a, wga = _tok(seed_reviews["given_tokens"], True)
    fam_p, wfp = _tok(seed_reviews["family_tokens"], False)
    giv_p, wgp = _tok(seed_reviews["given_tokens"], False)
    style_c = dict(seed_reviews.get("name_style") or []) or _STYLE_DEFAULT
    styles = list(style_c)
    sw = np.array([style_c[s] for s in styles], dtype=float)
    ph = seed_reviews.get("placeholder_names") or [["Tài Khoản Zalo", 1]]
    ph_names, ph_w = [p[0] for p in ph], np.array([p[1] for p in ph], dtype=float)

    st = rng.choice(len(styles), size=n_users, p=sw / sw.sum())
    # rút trước toàn bộ chỉ số token (vector hoá, nhanh với 400k người dùng)
    i_ph = rng.choice(len(ph_names), size=n_users, p=ph_w / ph_w.sum())
    i_fp, i_gp = rng.choice(len(fam_p), size=n_users, p=wfp), rng.choice(len(giv_p), size=n_users, p=wgp)
    i_fa, i_ga = rng.choice(len(fam_a), size=n_users, p=wfa), rng.choice(len(giv_a), size=n_users, p=wga)
    i_m = rng.choice(len(mid_a), size=(n_users, 2), p=wma)
    n_mid = rng.choice([0, 1, 1, 1, 2], size=n_users)
    u_plain, u_rev = rng.random(n_users), rng.random(n_users)
    names = []
    for i in range(n_users):
        s = styles[st[i]]
        if s == "placeholder":
            names.append(ph_names[i_ph[i]])
            continue
        if s == "no_accent" and u_plain[i] < 0.5:
            parts = [fam_p[i_fp[i]], giv_p[i_gp[i]]]
        else:
            parts = [fam_a[i_fa[i]]] + [mid_a[i_m[i, k]] for k in range(n_mid[i])] + [giv_a[i_ga[i]]]
            if u_rev[i] < 0.08:                          # 'Anh Nguyễn' : tên trước họ sau
                parts = parts[-1:] + parts[:-1]
        name = " ".join(parts)
        if s == "no_accent":
            name = strip_accents(name)
        elif s == "upper":
            name = name.upper()
        elif s == "lower":
            name = name.lower()
        elif s == "one_token":
            name = parts[-1]
        elif s == "digits":
            name = f"{strip_accents(parts[-1]).lower()}{rng.integers(10, 9999)}"
        names.append(name)
    # thâm niên: seed 99% 'Đã tham gia N năm' -> lognormal trung vị ~4 năm, tối thiểu 20 ngày
    join_days = np.clip(rng.lognormal(np.log(4 * 365), 0.55, n_users), 20, 11 * 365)
    written = np.clip(np.round(rng.lognormal(np.log(17), 1.45, n_users)), 1, 5000).astype(int)
    thanked = np.where(rng.random(n_users) < 0.62, 0,
                       np.round(rng.lognormal(np.log(5), 1.2, n_users))).astype(int)
    weight = 1.0 / np.power(np.arange(1, n_users + 1), 0.75)       # mức hoạt động Zipf
    rng.shuffle(weight)
    weight = weight / weight.sum()
    return {"name": np.array(names, dtype=object), "join_days": join_days, "written": written,
            "thanked": thanked, "weight": weight, "cdf": np.cumsum(weight)}


# ----------------------------------------------------------------------------- seller tổng hợp
_SUFFIX_FALLBACK = ["Store", "Shop", "Official", "Mall", "House", "VN", "Việt Nam", "Books", "Home"]


def seller_vocab(real_names):
    words = [w for n in real_names for w in re.findall(r"[^\s\-_.|]+", n)]
    last = {}
    for n in real_names:
        ws = n.split()
        if len(ws) >= 2:
            last[ws[-1]] = last.get(ws[-1], 0) + 1
    suffix = [w for w, c in sorted(last.items(), key=lambda kv: -kv[1]) if c >= 3 and len(w) >= 2][:40]
    suffix = suffix or _SUFFIX_FALLBACK
    core = sorted({w for w in words if 3 <= len(w) <= 12 and w not in suffix and not w.isdigit()
                   and w.lower() not in ("official", "store", "shop", "chính", "hãng")})
    return core, suffix


def synth_seller_names(n, real_names, rng):
    core, suffix = seller_vocab(real_names)
    taken = {x.lower() for x in real_names}
    out = []
    while len(out) < n:
        k = rng.choice([1, 1, 2])
        parts = [core[rng.integers(len(core))] for _ in range(k)]
        r = rng.random()
        if r < 0.62:
            parts.append(suffix[rng.integers(len(suffix))])
        elif r < 0.72:
            parts = ["Nhà sách"] + parts if rng.random() < 0.5 else ["Shop"] + parts
        name = " ".join(parts)
        if name.lower() not in taken and len(name) <= 40:
            taken.add(name.lower())
            out.append(name)
    return out


# ----------------------------------------------------------------------------- biến thể tên
def name_variant(name, rng):
    """Một biến thể 'cùng thực thể' như dữ liệu sàn thật: hoa/thường, bỏ khoảng trắng, hậu tố Official / VN,
    lỗi gõ 1 ký tự. Trả về chuỗi khác name (nếu không tạo được thì trả name)."""
    ops = ["upper", "title", "nospace", "official", "vn", "typo", "chinhhang"]
    for _ in range(6):
        op = ops[rng.integers(len(ops))]
        if op == "upper":
            v = name.upper()
        elif op == "title":
            v = name.title()
        elif op == "nospace":
            v = name.replace(" ", "")
        elif op == "official":
            v = f"{name} Official"
        elif op == "vn":
            v = f"{name} VN"
        elif op == "chinhhang":
            v = f"{name} Chính Hãng"
        else:
            if len(name) < 5:
                continue
            i = int(rng.integers(1, len(name) - 2))
            v = name[:i] + name[i + 1] + name[i] + name[i + 2:]
        if v != name and v.strip():
            return v
    return name
