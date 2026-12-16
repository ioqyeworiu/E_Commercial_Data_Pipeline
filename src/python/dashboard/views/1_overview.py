"""Dashboard 1: Tổng quan thị trường, bản 1 trang dọc (8 KPI 2 hàng + 7 biểu đồ).

Bố cục 1 trang dọc: 8 thẻ KPI [1.1] (2 hàng x 4), rồi 7 biểu đồ [1.2] [1.3] [1.5] [1.6] [1.7] [1.8] [1.9]
(01_overview.sql). Treemap [1.4] không còn hiển thị trên trang này nhưng truy vấn vẫn giữ trong SQL."""
import pandas as pd
import streamlit as st

from core import charts as C
from core import filters, theme
from core.components import legend
from core.components import (card, fmt_count, fmt_num, fmt_pct, fmt_vnd, growth_delta, kpi, money_scale,
                             page_header)
from core.queries import sale_dates

page_header(1, "Tổng quan thị trường", intro=False)
flt = filters.filter_bar(dates=True, category=False)
t = theme.tokens()

# ---- [1.1] 8 thẻ KPI, xếp 2 hàng x 4 thẻ
with card("1.1", flt, border=False) as df:
    if df is not None:
        r = df.iloc[0]
        c = st.columns(4)
        kpi(c[0], "Doanh thu ước tính", fmt_vnd(r.revenue), icon="payments",
            help=f"Tổng {fmt_num(r.days)} ngày tin cậy trong kỳ")
        kpi(c[1], "Doanh thu / ngày", fmt_vnd(r.revenue_per_day), growth_delta(r.revenue_per_day_growth_pct),
            delta_desc="so với kỳ trước", icon="calendar_today")
        kpi(c[2], "Số bán / ngày", fmt_count(r.units_per_day), growth_delta(r.units_per_day_growth_pct),
            delta_desc="so với kỳ trước", icon="shopping_bag")
        kpi(c[3], "Giá bán bình quân", fmt_vnd(r.avg_selling_price), icon="sell",
            help="Doanh thu / số bán: bình quân gia quyền theo lượng bán")
        c = st.columns(4)
        kpi(c[0], "Sản phẩm có bán / ngày", fmt_count(r.products_selling_per_day), icon="inventory_2",
            help=f"Tổng số bán trong kỳ: {fmt_count(r.units)}")
        kpi(c[1], "% giảm giá trung bình", fmt_pct(r.avg_discount_pct), icon="percent",
            help=f"{fmt_pct(r.discounted_share_pct)} lượt sản phẩm-ngày có giảm giá")
        kpi(c[2], "Rating trung bình", f"{fmt_num(r.avg_rating, 2)} ★", icon="star",
            help=f"{fmt_count(r.new_ratings)} lượt đánh giá mới trong kỳ")
        kpi(c[3], "Seller / brand hoạt động", f"{fmt_count(r.active_sellers)} / {fmt_count(r.active_brands)}", icon="storefront",
            help=f"{fmt_count(r.price_changes)} lần đổi giá, {fmt_count(r.inflated_events)} lần nghi giảm giá ảo")

# ---- Hàng 1: ① xu hướng | ② danh mục cấp 1
left, right = st.columns([2, 1])
with left:
    with card("1.2", flt) as df:
        if df is not None:
            x = pd.to_datetime(df.full_date)
            k, unit = money_scale(df.revenue_est)
            f = C.two_panel(f"Doanh thu ước tính ({unit})", "% giảm giá trung bình", height=420)
            sale = sale_dates()
            is_sale = [d.date() in sale for d in x]
            f.add_bar(x=x, y=df.revenue_est / k, name="Doanh thu / ngày", row=1, col=1,
                      marker_color=[t.sale if v else t.neutral for v in is_sale],
                      customdata=df[["day_name", "units_sold_est", "products_selling"]],
                      hovertemplate="%{x|%d/%m/%Y} · %{customdata[0]}<br>Doanh thu: %{y:,.2f} " + unit +
                                    "<br>Số bán: %{customdata[1]:,.0f}<br>SP có bán: %{customdata[2]:,.0f}<extra></extra>")
            f.add_scatter(x=x, y=df.revenue_ma7 / k, name="TB trượt 7 ngày", mode="lines",
                          line=dict(color=t.seq[-2], width=2.5), row=1, col=1,
                          hovertemplate="TB 7 ngày: %{y:,.2f} " + unit + "<extra></extra>")
            f.add_scatter(x=x, y=df.avg_discount_pct, name="% giảm TB", mode="lines+markers", showlegend=False,
                          line=dict(color=t.muted), row=2, col=1,
                          marker=dict(size=[10 if v else 6 for v in is_sale],
                                      color=[t.sale if v else t.muted for v in is_sale]),
                          hovertemplate="%{x|%d/%m/%Y}<br>% giảm TB: %{y:,.1f}%<extra></extra>")
            f.update_yaxes(ticksuffix="%", row=2, col=1)
            C.mark_sale_days(f, x, rows=[1, 2])
            C.date_axis(f)
            C.show(f, "c12")
            legend([(t.sale, "Ngày sale"), (t.neutral, "Ngày thường"), (t.seq[-2], "TB trượt 7 ngày")])
with right:
    with card("1.3", flt) as df:
        if df is not None:
            d = df.sort_values("revenue", ascending=False)
            k, unit = money_scale(d.revenue)
            top3 = list(d.category_level_1[:3])
            f = C.fig(height=max(340, 27 * len(d) + 90))
            f.add_bar(y=d.category_level_1, x=d.revenue / k, orientation="h",
                      marker_color=theme.emphasis(d.category_level_1, top3),
                      text=[f"{fmt_pct(s)} · {fmt_pct(g, 1, signed=True)}"
                            for s, g in zip(d.revenue_share_pct, d.revenue_per_day_growth_pct)],
                      textposition="outside", cliponaxis=False, textfont=dict(color=t.ink2, size=11),
                      customdata=d[["revenue_share_pct", "units", "avg_selling_price", "revenue_per_day_growth_pct"]],
                      hovertemplate="<b>%{y}</b><br>Doanh thu: %{x:,.2f} " + unit +
                                    "<br>Thị phần: %{customdata[0]:,.1f}%<br>Số bán: %{customdata[1]:,.0f}"
                                    "<br>Giá bán BQ: %{customdata[2]:,.0f} ₫"
                                    "<br>Tăng trưởng DT/ngày: %{customdata[3]:+,.1f}%<extra></extra>")
            f.update_yaxes(autorange="reversed", tickfont=dict(size=12, color=t.ink2))
            f.update_xaxes(title_text=f"Doanh thu ({unit})")
            C.pad_x(f, d.revenue / k, pad=0.75)
            f.update_layout(showlegend=False, margin=dict(l=8, r=16, t=16, b=8))
            C.show(f, "c13")
            legend([(t.series[0], "Top 3"), (t.neutral, "Còn lại")])

# ---- Hàng 2: ③ ngày sale | ④ thứ trong tuần
left, right = st.columns(2)
with left:
    with card("1.5", flt) as df:
        if df is not None:
            d = df.copy()
            sale_soft = theme.rgba(t.sale, 0.55)
            colors = [t.neutral if v == "Ngày thường" else (sale_soft if v == "Ngày sau sale" else t.sale)
                      for v in d.day_type]
            k, unit = money_scale(d.revenue_per_day)
            f = C.fig(height=300)
            f.add_bar(y=d.day_type, x=d.revenue_per_day / k, orientation="h", marker_color=colors,
                      text=[f"×{fmt_num(v, 2)}" for v in d.revenue_uplift_vs_normal], textposition="outside",
                      cliponaxis=False, textfont=dict(color=t.ink2, size=11),
                      customdata=d[["days", "units_per_product_day", "avg_discount_pct"]],
                      hovertemplate="<b>%{y}</b> (%{customdata[0]} ngày)<br>Doanh thu/ngày: %{x:,.2f} " + unit +
                                    "<br>Bán TB/SP/ngày: %{customdata[1]:,.2f}"
                                    "<br>% giảm TB: %{customdata[2]:,.1f}%<extra></extra>")
            f.update_yaxes(autorange="reversed")
            f.update_xaxes(title_text=f"Doanh thu / ngày ({unit})")
            C.pad_x(f, d.revenue_per_day / k, pad=0.3)
            f.update_layout(showlegend=False, margin=dict(l=8, r=16, t=16, b=8))
            C.show(f, "c15")
with right:
    with card("1.6", flt) as df:
        if df is not None:
            k, unit = money_scale(df.revenue_per_day)
            d = df.assign(rev=df.revenue_per_day / k)
            f = C.column(d, "day_name", "rev", height=300, y_title=f"Doanh thu / ngày ({unit})",
                         color=theme.diverging_sign(d.vs_week_avg_pct, dead_zone=2),
                         text=[fmt_pct(v, 1, signed=True) for v in d.vs_week_avg_pct],
                         customdata=d[["days", "units_per_day"]],
                         hover="<b>%{x}</b> (%{customdata[0]} ngày)<br>Doanh thu/ngày: %{y:,.2f} " + unit +
                               "<br>Số bán/ngày: %{customdata[1]:,.0f}<extra></extra>")
            f.update_xaxes(categoryorder="array", categoryarray=list(d.day_name))
            best = d.loc[d.rev.idxmax()]
            f.add_annotation(x=best.day_name, y=best.rev, text="<b>cao nhất</b>", showarrow=False,
                             yanchor="bottom", yshift=22, font=dict(size=11, color=t.ink))
            C.pad_y(f, d.rev, pad=0.2)
            C.show(f, "c16")
            legend([(t.series[0], "Cao hơn TB tuần > 2%"), (theme.neg(t), "Thấp hơn TB tuần > 2%"),
                    (t.neutral, "Chênh lệch không đáng kể")])

# ---- Hàng 3: ⑤ top brand | ⑥ khoảng giá | ⑦ rating
c5, c6, c7 = st.columns([1, 1.2, 1])
with c5:
    with card("1.7", flt) as df:
        if df is not None:
            d = df.sort_values("revenue", ascending=False).head(10)
            k, unit = money_scale(d.revenue)
            f = C.fig(height=340)
            f.add_bar(y=d.brand_name, x=d.revenue / k, orientation="h",
                      marker_color=theme.emphasis(d.brand_name, list(d.brand_name[:3])),
                      text=[fmt_pct(v) for v in d.revenue_share_pct], textposition="outside", cliponaxis=False,
                      textfont=dict(color=t.ink2, size=11), customdata=d[["revenue_share_pct"]],
                      hovertemplate="<b>%{y}</b><br>Doanh thu: %{x:,.2f} " + unit +
                                    "<br>Thị phần: %{customdata[0]:,.1f}%<extra></extra>")
            f.update_yaxes(autorange="reversed", tickfont=dict(size=12, color=t.ink2))
            f.update_xaxes(title_text=f"Doanh thu ({unit})")
            C.pad_x(f, d.revenue / k, pad=0.2)
            f.update_layout(showlegend=False, margin=dict(l=8, r=16, t=16, b=8))
            C.show(f, "c17")
            legend([(t.series[0], "Top 3"), (t.neutral, "Còn lại")])
with c6:
    with card("1.8", flt) as df:
        if df is not None:
            f = C.fig(height=340)
            f.add_bar(x=df.price_band, y=df.products_share_pct, name="% số sản phẩm", marker_color=t.neutral,
                      hovertemplate="<b>%{x}</b><br>% số sản phẩm: %{y:,.1f}%<extra></extra>")
            f.add_bar(x=df.price_band, y=df.revenue_share_pct, name="% doanh thu", marker_color=t.seq[-2],
                      hovertemplate="<b>%{x}</b><br>% doanh thu: %{y:,.1f}%<extra></extra>")
            f.update_layout(barmode="group", legend=dict(orientation="h", y=1.08, x=0), margin=dict(l=8, r=16, t=16, b=8))
            f.update_xaxes(categoryorder="array", categoryarray=list(df.price_band), title_text="Khoảng giá (₫)")
            f.update_yaxes(ticksuffix="%")
            C.show(f, "c18")
with c7:
    with card("1.9", flt) as df:
        if df is not None:
            d = df.sort_values("stars", ascending=False)
            labels = [f"{int(s)} ★" for s in d.stars]
            f = C.fig(height=340)
            f.add_bar(y=labels, x=d.pct, orientation="h",
                      marker_color=[t.sale if int(s) == 1 else (t.seq[-2] if int(s) == 5 else t.neutral) for s in d.stars],
                      text=[f"{fmt_pct(v)} · {fmt_count(n)}" for v, n in zip(d.pct, d.reviews)],
                      textposition="outside", cliponaxis=False, textfont=dict(color=t.ink2, size=11),
                      hovertemplate="<b>%{y}</b><br>Tỉ lệ: %{x:,.1f}%<extra></extra>")
            f.update_yaxes(autorange="reversed", tickfont=dict(size=12, color=t.ink2))
            f.update_xaxes(ticksuffix="%")
            C.pad_x(f, d.pct, pad=0.55)
            f.update_layout(showlegend=False, margin=dict(l=8, r=16, t=16, b=8))
            C.show(f, "c19")