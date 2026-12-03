"""Văn bản: tên sản phẩm (từ tên thật cùng danh mục lá), mô tả ngắn, additionalInfo, bình luận."""
import re

import numpy as np

_SEP = re.compile(r"\s+(?:-|–|\||/)\s+|,\s+|\s+\(")
_CODE = re.compile(r"\b(?=[A-Za-z0-9-]*\d)(?=[A-Za-z0-9-]*[A-Za-z])[A-Za-z0-9-]{3,12}\b")
_QTY = re.compile(r"\b(\d+(?:[.,]\d+)?)\s?(ml|ML|g|gr|kg|Kg|cm|mm|L|l|W|mAh|GB|inch|m|viên|cái|chiếc|món)\b")
_COMBO = re.compile(r"\b(Combo|Set|Bộ|Hộp)\s+(\d+)\b", re.I)
_PLACEHOLDER_BRANDS = {"", "OEM", "No Brand", "NoBrand"}


def _new_code(code, rng):
    out = []
    for ch in code:
        if ch.isdigit():
            out.append(str(rng.integers(10)))
        elif ch.isalpha():
            c = chr(ord("A") + int(rng.integers(26)))
            out.append(c if ch.isupper() else c.lower())
        else:
            out.append(ch)
    return "".join(out)


def _new_qty(m, rng):
    v = float(m.group(1).replace(",", "."))
    f = rng.choice([0.5, 1, 1, 1.5, 2, 3])
    nv = v * f
    nv = int(round(nv)) if nv >= 10 or v.is_integer() else round(nv, 1)
    return f"{nv}{' ' if ' ' in m.group(0) else ''}{m.group(2)}"


def make_title(titles, brand, leaf_brands, rng):
    """Mẫu = 1 tên thật cùng lá ; 50% ghép đầu của tên này với đuôi của tên khác ; thay brand, mã model,
    số lượng / dung tích, 'Combo N'. Không bịa brand: chỉ dùng brand của sản phẩm."""
    t = titles[rng.integers(len(titles))]
    if rng.random() < 0.5 and len(titles) > 1:
        t2 = titles[rng.integers(len(titles))]
        a, b = _SEP.split(t, maxsplit=1), _SEP.split(t2, maxsplit=1)
        if len(a) == 2 and len(b) == 2:
            sep = _SEP.search(t2).group(0)
            t = a[0] + sep + b[1]
    for ob in leaf_brands:                          # thay brand thật xuất hiện trong mẫu
        if ob and ob not in _PLACEHOLDER_BRANDS and len(ob) >= 3 and ob.lower() in t.lower():
            rep = "" if brand in _PLACEHOLDER_BRANDS or brand is None else brand
            t = re.sub(re.escape(ob), rep, t, count=1, flags=re.I)
            break
    t = _CODE.sub(lambda m: _new_code(m.group(0), rng) if rng.random() < 0.7 else m.group(0), t)
    t = _QTY.sub(lambda m: _new_qty(m, rng) if rng.random() < 0.6 else m.group(0), t)
    t = _COMBO.sub(lambda m: f"{m.group(1)} {rng.integers(2, 6)}", t)
    t = re.sub(r"\s{2,}", " ", t).strip(" -–|,")
    return t[:200] if t else titles[0]


# ----------------------------------------------------------------------------- mô tả ngắn
_OPEN = ["{t} là lựa chọn phù hợp cho nhu cầu sử dụng hằng ngày.",
         "{t} được nhiều khách hàng tin dùng.",
         "Sản phẩm {t} chính hãng, đóng gói cẩn thận.",
         "{t} - thiết kế tiện dụng, dễ sử dụng."]
_ATTR = ["{k}: {v}.", "Sản phẩm có {k_l} {v}.", "{k} {v}, phù hợp nhiều đối tượng."]
_CARE = ["Bảo quản nơi khô ráo, tránh ánh nắng trực tiếp.", "Đọc kỹ hướng dẫn trước khi sử dụng.",
         "Hàng được kiểm tra kỹ trước khi giao.", "Đổi trả theo chính sách của Tiki.",
         "Màu sắc thực tế có thể chênh lệch nhẹ do ánh sáng."]


def make_description(title, pairs, rng):
    short = title if len(title) <= 80 else title[:80].rsplit(" ", 1)[0]
    parts = [_OPEN[rng.integers(len(_OPEN))].format(t=short)]
    for k, v in pairs[: int(rng.integers(2, 4))]:
        parts.append(_ATTR[rng.integers(len(_ATTR))].format(k=k, k_l=k.lower(), v=v))
    parts.append(_CARE[rng.integers(len(_CARE))])
    d = " ".join(parts)
    return d[:450]


def additional_pairs(l1_ai, brand, rng):
    """5–8 cặp (key, value) từ hồ sơ additionalInfo thật của danh mục cấp 1 ; key 'Thương hiệu' theo brand."""
    keys = [k for k, vals in l1_ai.items() if vals]
    if not keys:
        return []
    kw = np.array([sum(c for _, c in l1_ai[k]) for k in keys], dtype=float)
    n = int(min(len(keys), rng.integers(5, 9)))
    pick = rng.choice(len(keys), size=n, replace=False, p=kw / kw.sum())
    out = []
    for i in pick:
        k = keys[i]
        vals = l1_ai[k]
        if "thương hiệu" in k.lower() and brand and brand not in _PLACEHOLDER_BRANDS:
            v = brand
        else:
            vw = np.array([c for _, c in vals], dtype=float)
            v = vals[rng.choice(len(vals), p=vw / vw.sum())][0]
        out.append((k, v))
    return out


def ainfo_list(pairs):
    return [f"key_{k}: value_{v}" for k, v in pairs]


# ----------------------------------------------------------------------------- bình luận
_CLAUSE_SPLIT = re.compile(r"(?<=[.!?…])\s+|\s*[,;]\s+|\n+")


def comment_pools(corpus):
    """corpus 'L1|sao' -> danh sách bình luận thật (đã ẩn danh). Tách thành mệnh đề để ghép lại đa dạng hơn."""
    pools = {}
    for cell, comments in corpus.items():
        l1, star = cell.rsplit("|", 1)
        star = int(star) if star.isdigit() else 0
        grp = "pos" if star >= 4 else ("mid" if star == 3 else "neg")
        for c in comments:
            for cl in _CLAUSE_SPLIT.split(c):
                cl = cl.strip(" .,!;")
                if 3 <= len(cl) <= 120:
                    pools.setdefault((l1, grp), []).append(cl)
                    pools.setdefault(("*", grp), []).append(cl)
            pools.setdefault(("whole", l1, grp), []).append(c)
            pools.setdefault(("whole", "*", grp), []).append(c)
    return pools


def make_comment(pools, l1, star, rng):
    grp = "pos" if star >= 4 else ("mid" if star == 3 else "neg")
    if rng.random() < 0.35:                                   # giữ nguyên 1 bình luận thật
        p = pools.get(("whole", l1, grp)) or pools.get(("whole", "*", grp)) or ["Sản phẩm tốt"]
        return p[rng.integers(len(p))]
    p = pools.get((l1, grp)) if len(pools.get((l1, grp), [])) >= 20 else pools.get(("*", grp))
    p = p or ["Sản phẩm tốt"]
    k = int(rng.choice([1, 1, 2, 2, 3]))
    cl = [p[rng.integers(len(p))] for _ in range(k)]
    s = ", ".join(dict.fromkeys(cl))
    s = s[0].upper() + s[1:]
    return s + rng.choice(["", "", ".", "!", " 👍", " ❤️", "..."])
