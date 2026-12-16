"""Dashboard 2: Danh mục & thương hiệu (02_category_brand.sql, [2.1]-[2.4], [2.6]).

Bố cục theo wireframe mới:
  hàng KPI (4 thẻ)  ->  [2.3] Top 15 brand | [2.2] Doanh thu theo ngày
                    ->  [2.6] Phân khúc giá | [2.4] HHI
                    ->  [2.1] Bảng hiệu suất danh mục (drill-down) ở cuối trang.
Đã bỏ: [2.5] ma trận brand, [2.7] ABC, [2.8] Pareto.
"""
from functools import partial

import pandas as pd
import streamlit as st

from core import charts as C
from core import filters, theme
from core.components import legend
from core.components import (card, color_sign, fmt_num, fmt_pct, fmt_vnd, growth_delta, insight, kpi, money_scale,
                             page_header, table)
from core.queries import category_options

page_header(2, "Danh mục & thương hiệu", intro=False)
flt = filters.filter_bar(dates=True, category=True)
t = theme.tokens()
cat = flt["category_l1"]

# Dữ liệu của các thẻ, dùng để tính KPI ở cuối script.
d21 = d23 = d24 = None

# Tạo trước 4 cột KPI để chúng nằm trên cùng; điền giá trị sau khi các thẻ bên dưới đã có dữ liệu.
kpi_cols = st.columns(4)


def overall_growth(df: pd.DataFrame) -> float | None:
    """Tăng trưởng doanh thu/ngày toàn bộ phạm vi, suy ra từ tăng trưởng từng dòng.

    Doanh thu/ngày kỳ trước của dòng i = revenue_i / (1 + g_i) (cùng số ngày giữa hai kỳ),
    nên tăng trưởng gộp = tổng revenue / tổng revenue kỳ trước - 1. Bỏ các dòng chưa có kỳ trước.
    """
    d = df.dropna(subset=["revenue_per_day_growth_pct"])
    d = d[d.revenue_per_day_growth_pct > -100]
    if d.empty:
        return None
    prev = (d.revenue / (1 + d.revenue_per_day_growth_pct / 100)).sum()
    return (d.revenue.sum() / prev - 1) * 100 if prev else None


# ---------------------------------------------------------------- hàng 2: [2.3] | [2.2]
left, right = st.columns([1, 1.45])

# ---- [2.3] top 15 brand
with left:
    with card("2.3", flt) as df:
        if df is not None:
            d23 = df
            d = df.copy()
            d["label"] = d.brand_name + d.brand_origin.map(lambda o: f"  ({o})" if o and o not in ("unknown", "") else "")
            top3 = list(d.label[:3])
            f = C.bar_h(d, "label", "market_share_pct", text=[fmt_pct(v, 2) for v in d.market_share_pct],
                        color=theme.emphasis(d.label, top3),
                        customdata=d[["revenue", "avg_selling_price", "avg_discount_pct", "avg_rating", "revenue_per_day_growth_pct"]],
                        hover="<b>%{y}</b><br>Thị phần: %{x:,.2f}%<br>Doanh thu: %{customdata[0]:,.0f} ₫"
                              "<br>Giá bán BQ: %{customdata[1]:,.0f} ₫<br>% giảm TB: %{customdata[2]:,.1f}%"
                              "<br>Rating: %{customdata[3]:,.2f}<br>Tăng trưởng/ngày: %{customdata[4]:+,.1f}%<extra></extra>",
                        x_title="Thị phần doanh thu (%)")
            C.pad_x(f, d.market_share_pct, pad=0.18)
            insight(f"3 brand dẫn đầu chiếm {fmt_pct(d.market_share_pct[:3].sum())} thị phần "
                    f"({', '.join(d.brand_name[:3])}).")
            C.show(f, "c23")
            legend([(t.series[0], "Top 3"), (t.neutral, "Còn lại")])
            with st.expander("Bảng chi tiết brand"):
                table(d, {"brand_name": ("Thương hiệu", "text"), "revenue": ("Doanh thu", "vndc"),
                          "avg_selling_price": ("Giá bán BQ", "vndc"), "avg_discount_pct": ("% giảm", "pct"),
                          "avg_rating": ("Rating", "star"), "revenue_per_day_growth_pct": ("Tăng trưởng", "pct_signed")},
                      style=lambda s: color_sign(s, ["revenue_per_day_growth_pct"]), height=280)

# ---- [2.2] stacked area top 5 + khác
with right:
    with card("2.2", flt) as df:
        if df is not None:
            k, unit = money_scale(df.groupby("full_date").revenue.sum())
            piv = df.pivot_table(index="full_date", columns="category", values="revenue", aggfunc="sum").fillna(0)
            order = [c for c in piv.sum().sort_values(ascending=False).index if c != theme.OTHER_LABEL]
            if theme.OTHER_LABEL in piv.columns:
                order.append(theme.OTHER_LABEL)
            colors = theme.entity_colors(order, category_options() if not cat else None)
            x = pd.to_datetime(piv.index)
            f = C.fig(height=420)
            for name in order:
                f.add_scatter(x=x, y=piv[name] / k, name=name, mode="lines", stackgroup="one",
                              line=dict(width=0.8, color=colors[name]), fillcolor=colors[name],
                              hovertemplate=f"{name}: " + "%{y:,.2f} " + unit + "<extra></extra>")
            f.update_layout(hovermode="x unified", legend=dict(traceorder="normal"))
            f.update_yaxes(title_text=f"Doanh thu ({unit})")
            C.mark_sale_days(f, x)
            C.date_axis(f)
            C.show(f, "c22")
            legend([(theme.rgba(t.sale, 0.25), "Vùng nền cam = ngày sale")])

# ---------------------------------------------------------------- hàng 3: [2.6] | [2.4]
left, right = st.columns(2)

# ---- [2.6] phân khúc giá
with left:
    with card("2.6", flt) as df:
        if df is not None:
            bands = sorted(df.price_band.unique())
            colors = dict(zip(bands, theme.ordinal(len(bands))))
            order = df.groupby("category_level_1").revenue.sum().sort_values(ascending=False).index.tolist()
            f = C.fig(height=max(260, 30 * len(order) + 110))
            for b in bands:
                sub = df[df.price_band == b].set_index("category_level_1").reindex(order)
                share = sub.revenue_share_in_category_pct.fillna(0)
                dark = bands.index(b) >= len(bands) / 2
                f.add_bar(y=order, x=share, name=b.split(". ", 1)[-1], orientation="h", marker_color=colors[b],
                          text=[fmt_pct(v, 0) if v >= 7 else "" for v in share], textposition="inside", insidetextanchor="middle",
                          textfont=dict(color="#ffffff" if (dark or t.mode == "dark") else t.ink, size=11),
                          customdata=sub[["revenue"]].fillna(0),
                          hovertemplate="<b>%{y}</b> · " + b.split(". ", 1)[-1] + "<br>%{x:,.1f}% doanh thu danh mục"
                                        "<br>Doanh thu: %{customdata[0]:,.0f} ₫<extra></extra>")
            f.update_layout(barmode="stack", legend=dict(traceorder="normal", title=dict(text="Phân khúc giá ")))
            f.update_yaxes(autorange="reversed", showgrid=False)
            f.update_xaxes(range=[0, 100], ticksuffix="%", showgrid=False)
            C.show(f, "c26")

# ---- [2.4] HHI
with right:
    with card("2.4", flt) as df:
        if df is not None:
            d24 = df
            d = df.sort_values("hhi", ascending=False)
            status = {"phân tán": theme.STATUS["good"], "tập trung vừa": theme.STATUS["warning"],
                      "tập trung cao": theme.STATUS["critical"]}
            f = C.bar_h(d, "category_level_1", "hhi", color=[status.get(s, t.neutral) for s in d.market_structure],
                        text=[f"{fmt_num(h)} · {s}" for h, s in zip(d.hhi, d.market_structure)],
                        customdata=d[["brands", "top1_share_pct", "top5_share_pct", "top10_share_pct"]],
                        hover="<b>%{y}</b><br>HHI: %{x:,.0f}<br>Số brand: %{customdata[0]:,.0f}"
                              "<br>Top 1: %{customdata[1]:,.1f}% · Top 5: %{customdata[2]:,.1f}% · Top 10: %{customdata[3]:,.1f}%<extra></extra>",
                        x_title="HHI")
            for thr, lbl in ((1000, "1.000"), (1800, "1.800")):
                if d.hhi.max() >= thr * 0.6:
                    C.ref_line(f, x=thr, text=lbl, position="top")
            C.pad_x(f, list(d.hhi) + [1000], pad=0.45)
            C.show(f, "c24")
            legend([(theme.STATUS["good"], "Phân tán (< 1.000)"), (theme.STATUS["warning"], "Tập trung vừa (1.000–1.800)"),
                    (theme.STATUS["critical"], "Tập trung cao (> 1.800)")])
            with st.expander("Bảng chi tiết HHI"):
                table(d, {"category_level_1": ("Danh mục", "text"), "brands": ("Số brand", "int"),
                          "top1_share_pct": ("Top 1", "pct"), "top5_share_pct": ("Top 5", "pct"),
                          "top10_share_pct": ("Top 10", "pct")}, height=280)

# ---------------------------------------------------------------- hàng 4: [2.1] bảng + drill-down
with card("2.1", flt) as df:
    if df is not None:
        d21 = df
        key = f"t21_{cat or 'all'}"
        spec = {
            "category": ("Danh mục", "text"),
            "revenue": ("Doanh thu", "vndc"),
            "revenue_share_pct": ("Thị phần", "share"),
            "revenue_per_day_growth_pct": ("Tăng trưởng/ngày", "pct_signed"),
            "units": ("Số bán", "count"),
            "products_per_day": ("SP/ngày", "int"),
            "sell_through_pct": ("% SP có bán", "pct"),
            "avg_sell_price": ("Giá niêm yết TB", "vndc"),
            "avg_discount_pct": ("% giảm TB", "pct"),
            "avg_rating": ("Rating TB", "star"),
            "price_changes": ("Lần đổi giá", "int"),
            "inflated_events": ("Nghi giảm giá ảo", "int"),
        }
        on_sel = "ignore" if cat else partial(filters.drill_category, key, list(df.category))
        table(df, spec, key=key, on_select=on_sel, style=lambda s: color_sign(s, ["revenue_per_day_growth_pct"]),
              height=min(38 + 35 * len(df), 520))
        if cat:
            st.button(f"← Về tất cả danh mục (đang xem: {cat})", on_click=filters.clear_category, type="tertiary")

# ---------------------------------------------------------------- 4 thẻ KPI (điền sau khi đã có dữ liệu)
# Dùng kpi() của core như trang 1: thẻ cao bằng nhau, có icon. Chú thích dài đưa vào help (dấu ?).

# 1) Doanh thu kỳ + tăng trưởng/ngày  [2.1]
if d21 is not None and len(d21):
    g = overall_growth(d21)
    kpi(kpi_cols[0], "Doanh thu kỳ", fmt_vnd(float(d21.revenue.sum())), growth_delta(g),
        delta_desc="so với kỳ trước", icon="payments",
        help="Tổng doanh thu ước tính trong kỳ. % so với kỳ trước tính trên doanh thu / ngày."
             + ("" if g is not None else " Chưa có kỳ trước để so sánh."))
else:
    kpi(kpi_cols[0], "Doanh thu kỳ", "—", icon="payments")

# 2) Số brand  [2.4]
#    Nếu đã chọn danh mục: số brand của danh mục đó. Nếu chưa: tổng theo từng danh mục cấp 1
#    (một brand bán ở nhiều danh mục sẽ được đếm nhiều lần; muốn số duy nhất cần thêm truy vấn COUNT DISTINCT).
if d24 is not None and len(d24):
    if cat:
        row = d24[d24.category_level_1 == cat]
        n, hint = (int(row.brands.iloc[0]), f"Số brand đang có bán trong {cat}") if len(row) else (None, "")
    else:
        n, hint = int(d24.brands.sum()), "Tổng theo từng danh mục cấp 1: brand bán ở nhiều danh mục được đếm nhiều lần."
    kpi(kpi_cols[1], "Số brand", fmt_num(n) if n is not None else "—", icon="storefront", help=hint or None)
else:
    kpi(kpi_cols[1], "Số brand", "—", icon="storefront")

# 3) Brand số 1  [2.3]
if d23 is not None and len(d23):
    top = d23.iloc[0]
    kpi(kpi_cols[2], "Brand số 1", str(top.brand_name), f"{fmt_pct(float(top.market_share_pct), 2)} thị phần",
        delta_color="off", icon="emoji_events", help=f"Doanh thu: {fmt_vnd(float(top.revenue))}")
else:
    kpi(kpi_cols[2], "Brand số 1", "—", icon="emoji_events")

# 4) HHI trung bình  [2.4]  (trung bình có trọng số theo doanh thu danh mục khi xem tất cả)
if d24 is not None and len(d24):
    if cat:
        row = d24[d24.category_level_1 == cat]
        hhi = float(row.hhi.iloc[0]) if len(row) else None
    else:
        w = None
        if d21 is not None and len(d21):
            w = d24.category_level_1.map(d21.set_index("category").revenue)
        hhi = float((d24.hhi * w).sum() / w.sum()) if w is not None and w.notna().any() and w.sum() > 0 \
            else float(d24.hhi.mean())
    label = "HHI trung bình" if not cat else f"HHI · {cat}"
    if hhi is None:
        kpi(kpi_cols[3], label, "—", icon="donut_large")
    else:
        text, accent, dcolor = (("Phân tán", None, "off") if hhi < 1000 else
                                ("Tập trung vừa", "warning", "off") if hhi <= 1800 else
                                ("Tập trung cao", "critical", "red"))
        kpi(kpi_cols[3], label, fmt_num(hhi), f"● {text}", delta_color=dcolor, icon="donut_large", accent=accent,
            help="HHI = tổng bình phương thị phần brand (0–10.000). < 1.000 phân tán · 1.000–1.800 tập trung vừa · "
                 "> 1.800 tập trung cao.")
else:
    kpi(kpi_cols[3], "HHI trung bình", "—", icon="donut_large")