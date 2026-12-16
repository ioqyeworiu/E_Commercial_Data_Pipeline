"""Dashboard 3: Người bán, bản rút gọn 1 trang dọc (03_seller.sql: [3.1] [3.2] [3.3] [3.7] [3.8])."""
import pandas as pd
import streamlit as st

from core import charts as C
from core import filters, theme
from core.components import legend
from core.components import (card, color_sign, fmt_count, fmt_num, fmt_pct, fmt_vnd, highlight_over, kpi, page_header,
                             table)
import plotly.graph_objects as go

page_header(3, "Người bán", intro=False)
flt = filters.filter_bar(dates=True, category=True)
t = theme.tokens()
OFFICIAL, REGULAR = t.series[0], t.neutral

# ---- [3.1] 4 thẻ KPI
with card("3.1", flt, border=False) as df:
    if df is not None:
        r = df.iloc[0]
        c = st.columns(4)
        kpi(c[0], "Seller hoạt động", fmt_count(r.active_sellers), icon="storefront",
            help=f"{fmt_count(r.sellers_with_sales)} seller có doanh thu trong kỳ")
        kpi(c[1], "Thị phần của official", fmt_pct(r.official_revenue_share_pct), icon="pie_chart",
            help=f"% doanh thu của shop official trong tổng doanh thu seller. "
                 f"{fmt_count(r.official_sellers)} shop official ({fmt_pct(r.official_sellers_pct)} số seller)")
        kpi(c[2], "Rating seller TB", f"{fmt_num(r.avg_seller_rating, 2)} ★", icon="star", help="Bỏ seller chưa có đánh giá")
        kpi(c[3], "Doanh thu trung vị / seller", fmt_vnd(r.median_seller_revenue), icon="payments",
            help=f"Trung vị (không bị kéo lệch bởi vài seller lớn). Trung bình mỗi seller có bán: "
                 f"{fmt_vnd(r.revenue_per_selling_seller)}")

# ---- [3.2] official vs thường | [3.7] doanh thu theo danh mục chính
left, right = st.columns(2)
with left:
    with card("3.2", flt) as df:
        if df is not None:
            d = df.set_index("seller_type")
            colors = {typ: (OFFICIAL if typ.startswith("Official") else REGULAR) for typ in d.index}

            # Donut thị phần doanh thu
            pie = C.fig(height=200)
            pie.add_trace(go.Pie(
                labels=list(d.index), values=[float(v) for v in d.revenue_share_pct], hole=0.62, sort=False,
                marker=dict(colors=[colors[x] for x in d.index]), textinfo="percent",
                hovertemplate="%{label}: %{value:,.1f}% doanh thu<extra></extra>"))
            pie.update_layout(margin=dict(l=8, r=8, t=8, b=8), legend=dict(orientation="v", x=1, y=0.5))
            C.show(pie, "c32a")

            # Cặp thanh so sánh theo từng chỉ số (độ dài so với giá trị lớn hơn của cặp)
            rows = [
                ("Số seller", "sellers", fmt_count),
                ("Thị phần doanh thu", "revenue_share_pct", fmt_pct),
                ("Doanh thu / seller / ngày", "revenue_per_seller_per_day", fmt_vnd),
                ("Sản phẩm / seller", "products_per_seller", lambda v: fmt_num(v, 1)),
                ("Giá bán bình quân", "avg_selling_price", fmt_vnd),
                ("% giảm giá TB", "avg_discount_pct", fmt_pct),
                ("Rating seller TB", "avg_seller_rating", lambda v: f"{fmt_num(v, 2)} ★"),
                ("Nghi giảm giá ảo / 1.000 lần đổi giá", "inflated_per_1k_changes", lambda v: fmt_num(v, 1)),
            ]
            labels = [x[0] for x in rows]
            bars = C.fig(height=60 + 52 * len(rows))
            for typ in d.index:
                pct = []
                for _, col, _ in rows:
                    v, mx = d.loc[typ, col], d[col].max()
                    pct.append(0.0 if pd.isna(v) or pd.isna(mx) or mx <= 0 else float(v) / float(mx) * 100)
                bars.add_bar(name=typ, orientation="h", y=labels, x=pct, marker_color=colors[typ],
                             text=[fn(d.loc[typ, col]) for _, col, fn in rows], textposition="outside", cliponaxis=False,
                             hovertemplate="<b>%{y}</b><br>" + typ + ": %{text}<extra></extra>")
            bars.update_layout(barmode="group", bargap=0.35, margin=dict(l=8, r=8, t=24, b=8),
                               legend=dict(orientation="h", x=0, y=1.08))
            bars.update_xaxes(visible=False, range=[0, 135])
            bars.update_yaxes(autorange="reversed")
            C.show(bars, "c32b")

with right:
    with card("3.7", flt) as df:
        if df is not None:
            d = df.copy()
            d["total"] = d.official_revenue + d.regular_revenue
            d = d.sort_values("total", ascending=False).reset_index(drop=True)
            d["share"] = d.total / d.total.sum() * 100
            d["official_pct"] = (d.official_revenue / d.total.where(d.total > 0) * 100).fillna(0)

            f = C.fig(height=80 + 36 * len(d))
            f.add_bar(name="Official", orientation="h", y=d.main_category, x=d.official_revenue, marker_color=OFFICIAL,
                      hovertemplate="<b>%{y}</b><br>Official: %{x:,.0f} ₫<extra></extra>")
            f.add_bar(name="Thường", orientation="h", y=d.main_category, x=d.regular_revenue, marker_color=REGULAR,
                      hovertemplate="<b>%{y}</b><br>Thường: %{x:,.0f} ₫<extra></extra>")
            f.update_layout(barmode="stack", margin=dict(l=8, r=16, t=24, b=8), legend=dict(orientation="h", x=0, y=1.08))
            f.update_yaxes(autorange="reversed")
            f.update_xaxes(title_text="Doanh thu (₫)")
            C.show(f, "c37")
            table(d, {
                "main_category": ("Danh mục", "text"), "total": ("Doanh thu", "vndc"),
                "share": ("Thị phần", "share"), "official_pct": ("% Official", "pct"),
            }, height=38 + 35 * len(d))

# ---- [3.8] top 3 rating cao nhất / thấp nhất
with card("3.8", flt) as df:
    if df is not None:
        cols = {
            "seller_name": ("Tên người bán", "text"),
            "seller_rating_cnt": ("Số lượt đánh giá", "count"),
            "seller_rating": ("Rating ★", "num2"),
        }
        hi_col, lo_col = st.columns(2)
        with hi_col:
            st.markdown("**▲ Top 3 rating cao nhất**")
            d = df[df.rating_group == "high"].head(3)
            table(d, cols, height=38 + 35 * max(len(d), 1))
        with lo_col:
            st.markdown("**▼ Top 3 rating thấp nhất**")
            d = df[df.rating_group == "low"].head(3)
            table(d, cols, height=38 + 35 * max(len(d), 1))

# ---- [3.3] top 10 seller theo doanh thu (SQL trả top 20, trang chỉ hiện 10 dòng đầu)
with card("3.3", flt) as df:
    if df is not None:
        d = df.head(10).copy()
        d["badge"] = d.badge.map(lambda b: "✓" if b == "official" else "")
        table(d, {
            "rank": ("#", "int"), "seller_name": ("Seller", "text"), "badge": ("Official", "text"),
            "main_category": ("Danh mục chính", "text"), "revenue": ("Doanh thu", "vndc"),
            "market_share_pct": ("Thị phần", "share"), "growth_pct": ("Tăng trưởng", "pct_signed"),
            "units": ("Số bán", "count"), "products_per_day": ("SP/ngày", "int"),
            "avg_discount_pct": ("% giảm", "pct"), "seller_rating": ("Rating seller", "num1"),
            "seller_rating_cnt": ("Lượt đánh giá", "count"),
            "negative_review_pct": ("% review tiêu cực", "pct"), "inflated_events": ("Nghi giảm giá ảo", "int"),
        }, style=lambda s: highlight_over(color_sign(s, ["growth_pct"]), "negative_review_pct", 15),
            height=38 + 35 * len(d))
        legend([(theme.STATUS["critical"], "% review tiêu cực ≥ 15%")])
