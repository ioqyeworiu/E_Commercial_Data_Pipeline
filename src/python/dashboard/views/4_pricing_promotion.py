"""Dashboard 4: Giá & khuyến mãi (04_pricing_promotion.sql).

Bố cục theo wireframe (1 trang cuộn dọc), số thứ tự card liền mạch từ trên xuống:
  ① [4.1] xu hướng đổi giá theo ngày   | ② [4.2] kết luận khuyến mãi theo ngày sale
  ③ [4.3] bảng điểm các ngày sale
  -- Phân tích một ngày sale (chọn sự kiện) --
  ④ [4.4] top seller giảm giá ảo
  ⑤ [4.5] top sản phẩm giảm giá ảo, phân trang 10 dòng / trang (drill-through sang trang sản phẩm)
Không hiện trên trang (vẫn còn trong SQL): [4.6] mức giảm vs lượng bán, [4.7] giảm hiển thị vs giảm thật theo danh mục,
[4.8] phân bố % đổi giá.
"""
from functools import partial

import pandas as pd
import streamlit as st

from core import charts as C
from core import filters, theme
from core.components import legend
from core.components import card, fmt_num, fmt_pct, missing, page_header, section, table
from core.queries import sale_events

PAGE_SIZE = 10   # số dòng mỗi trang của bảng [4.5]

filters.goto_product_if_requested()   # drill-through từ bảng [4.5]
page_header(4, "Giá & khuyến mãi", intro=False)
flt = filters.filter_bar(dates=True, category=True)
t = theme.tokens()
UP, DOWN = theme.neg(t), t.series[0]          # tăng giá = đỏ (chiều xấu), giảm giá = xanh (cặp diverging)
VERDICT = theme.verdict_colors(t)

# ---- Hàng 1: ① [4.1] số lần đổi giá | ② [4.2] kết luận khuyến mãi
left, right = st.columns([2, 1])

with left:
    with card("4.1", flt) as df:
        if df is not None:
            x = pd.to_datetime(df.full_date)
            f = C.two_panel("Lần đổi giá / ngày", "Nghi giảm giá ảo / ngày", height=470)
            for col, name, color in (("price_down", "Giảm giá", DOWN), ("price_up", "Tăng giá", UP),
                                     ("list_price_only", "Chỉ đổi giá gốc", t.neutral)):
                f.add_bar(x=x, y=df[col], name=name, marker_color=color, row=1, col=1,
                          hovertemplate=f"{name}: " + "%{y:,.0f}<extra></extra>")
            f.add_scatter(x=x, y=df.inflated_events, name="Nghi giảm giá ảo", mode="lines+markers", showlegend=False,
                          line=dict(color=theme.STATUS["critical"]), marker=dict(size=6), row=2, col=1,
                          customdata=df[["changes_per_100_products"]],
                          hovertemplate="Nghi giảm giá ảo: %{y:,.0f}<br>Đổi giá / 100 SP: %{customdata[0]:,.2f}<extra></extra>")
            f.update_layout(barmode="stack", hovermode="x unified")
            C.mark_sale_days(f, x, rows=[1, 2])
            C.date_axis(f)
            if x.nunique() <= 14:   # ít ngày: mỗi ngày đúng một nhãn, không lặp "10/12, 10/12, 11/12, 11/12..."
                days = sorted(x.unique())
                f.update_xaxes(tickmode="array", tickvals=days, ticktext=[pd.Timestamp(d).strftime("%d/%m") for d in days])
            C.show(f, "c41")
            legend([(theme.rgba(t.sale, 0.25), "Vùng nền cam = ngày sale")])

with right:
    with card("4.2", flt) as df:
        if df is not None:
            # mới nhất trước, theo event_date (sale_events() đã sắp sẵn). Không tách tên kiểu "D.M": có cả 'Black Friday'
            order = [e for e in sale_events() if e in set(df.sale_event)]
            events = order + [e for e in df.sale_event.unique() if e not in order]
            verdicts = [v for v in theme.VERDICT_ORDER if v in set(df.discount_verdict)] + \
                       [v for v in df.discount_verdict.unique() if v not in theme.VERDICT_ORDER]
            f = C.fig(height=470)   # cùng chiều cao với [4.1] để hai thẻ cân nhau
            for v in verdicts:
                sub = df[df.discount_verdict == v].set_index("sale_event").reindex(events)
                pct = sub.products_pct.fillna(0)
                dark_text = v in ("giảm danh nghĩa", "không đủ dữ liệu") or (v == "không giảm" and t.mode == "light")
                f.add_bar(y=[f"Sale {e}" for e in events], x=pct, name=v, orientation="h",
                          marker_color=VERDICT.get(v, t.neutral),
                          text=[fmt_pct(p, 0) if p >= 4 else "" for p in pct], textposition="inside",
                          insidetextanchor="middle",
                          textfont=dict(color="#0b0b0b" if dark_text else "#ffffff", size=12),
                          customdata=sub[["products", "avg_shown_discount_pct", "avg_real_discount_pct", "median_uplift"]].fillna(0),
                          hovertemplate=f"<b>{v}</b> · " + "%{y}<br>%{x:,.1f}% sản phẩm (%{customdata[0]:,.0f})"
                                        "<br>% giảm hiển thị TB: %{customdata[1]:,.1f}%<br>% giảm thật TB: %{customdata[2]:,.1f}%"
                                        "<br>Uplift trung vị: ×%{customdata[3]:,.2f}<extra></extra>")
            f.update_layout(barmode="stack", legend=dict(traceorder="normal", orientation="h", y=-0.12))
            f.update_xaxes(range=[0, 100], ticksuffix="%", showgrid=False)
            f.update_yaxes(showgrid=False)
            C.show(f, "c42")
            # cột hẹp: gấp bảng uplift vào expander thay vì để lộ sẵn
            with st.expander("Uplift trung vị theo kết luận (bán ngày sale / bán TB ngày thường)"):
                piv = df.pivot_table(index="discount_verdict", columns="sale_event", values="median_uplift").reindex(verdicts)
                piv = piv[[e for e in events if e in piv.columns]]
                piv.columns = [f"Uplift {c}" for c in piv.columns]
                st.dataframe(piv.map(lambda v: "—" if missing(v) else f"×{fmt_num(v, 2)}").reset_index()
                             .rename(columns={"discount_verdict": "Kết luận"}), hide_index=True, width="stretch")

# ---- ③ [4.3] bảng điểm ngày sale
with card("4.3", flt) as df:
    if df is not None:
        d = df.copy()
        d["median_uplift_x"] = d.median_uplift.map(lambda v: "—" if missing(v) else f"×{fmt_num(v, 2)}")
        table(d, {
            "sale_event": ("Sự kiện", "text"), "event_date": ("Ngày", "date"),
            "products_on_event_day": ("SP có mặt", "int"), "participants": ("SP tham gia", "int"),
            "participation_pct": ("% tham gia", "pct"), "avg_shown_discount_pct": ("% giảm hiển thị", "pct"),
            "avg_real_discount_pct": ("% giảm thật", "pct"), "real_deal_pct": ("% giảm thật ≥ 5%", "pct"),
            "lowest_30d_pct": ("% giá thấp nhất 30 ngày", "pct"), "fake_discount_products": ("SP giảm giá ảo", "int"),
            "fake_discount_pct": ("% giảm giá ảo", "pct"), "units_event_day": ("Bán ngày sale", "int"),
            "units_next_day": ("Bán ngày sau", "int"), "revenue_event_day": ("Doanh thu ngày sale", "vndc"),
            "median_uplift_x": ("Uplift trung vị", "text"), "avg_baseline_days": ("Ngày nền TB", "num1"),
        })

# ---- Phân tích một ngày sale: [4.4] [4.5]
section("Phân tích một ngày sale")
filters.event_picker()
flt = filters.current()
ev = flt["sale_event"]

# ---- ④ [4.4] top seller giảm giá ảo (full width)
with card("4.4", flt) as df:
    if df is not None:
        d = df.copy()
        d["label"] = d.seller_name + d.badge.map(lambda b: " ✓" if b == "official" else "")
        f = C.bar_h(d, "label", "fake_discount_products", color=theme.neg(t),
                    text=[f"{fmt_num(n)} SP · {fmt_pct(p)}" for n, p in zip(d.fake_discount_products, d.fake_discount_pct)],
                    customdata=d[["products_on_event_day", "avg_list_inflation_pct", "avg_real_discount_pct", "fake_discount_revenue"]],
                    hover="<b>%{y}</b><br>SP giảm giá ảo: %{x:,.0f} / %{customdata[0]:,.0f}"
                          "<br>Giá gốc bị nâng TB: %{customdata[1]:+,.1f}%<br>% giảm thật TB: %{customdata[2]:,.1f}%"
                          "<br>Doanh thu từ các SP này: %{customdata[3]:,.0f} ₫<extra></extra>",
                    x_title="Số sản phẩm giảm giá ảo")
        C.pad_x(f, d.fake_discount_products, pad=0.35)
        C.show(f, "c44")
        st.caption("✓ = shop official")


# ---- ⑤ [4.5] top sản phẩm giảm giá ảo, phân trang
def _go_page(k: str, delta: int, last: int) -> None:
    """Callback nút Trước / Sau: đổi số trang, kẹp trong [1, last]."""
    st.session_state[k] = min(max(st.session_state.get(k, 1) + delta, 1), last)


with card("4.5", flt) as df:
    if df is not None:
        base = f"t45_{ev}_{flt['category_l1']}"       # đổi sự kiện / danh mục -> trang riêng, tự về trang 1
        pk = f"{base}_page"
        total = len(df)
        last = max(1, -(-total // PAGE_SIZE))                       # số trang, làm tròn lên
        page = min(max(int(st.session_state.get(pk, 1)), 1), last)  # kẹp trong [1, last]
        st.session_state[pk] = page
        start = (page - 1) * PAGE_SIZE
        chunk = df.iloc[start:start + PAGE_SIZE]
        key = f"{base}_p{page}"                                     # đổi key theo trang để bỏ chọn dòng cũ
        table(chunk, {
            "product_id": ("ID", "text"), "title": ("Sản phẩm", "text"), "category_level_1": ("Danh mục", "text"),
            "brand_name": ("Thương hiệu", "text"), "seller_name": ("Seller", "text"),
            "ref_list_median_30d": ("Giá gốc thường", "vnd"), "event_list_price": ("Giá gốc ngày sale", "vnd"),
            "list_inflation_pct": ("Giá gốc nâng", "pct_signed"), "shown_discount_pct": ("% giảm hiển thị", "pct"),
            "ref_sell_median_30d": ("Giá bán thường", "vnd"), "event_sell_price": ("Giá bán ngày sale", "vnd"),
            "real_discount_pct": ("% giảm thật", "pct_signed"), "units_event_day": ("Bán ngày sale", "int"),
            "revenue_event_day": ("Doanh thu", "vndc"),
        }, key=key, on_select=partial(filters.pick_product, key, list(chunk.product_id), True),
            height=38 + 35 * len(chunk) + 3)                        # vừa đủ số dòng của trang, không có thanh cuộn dọc
        prev_col, mid_col, next_col = st.columns([1, 3, 1], vertical_alignment="center")
        prev_col.button("← Trước", key=f"{pk}_prev", on_click=_go_page, args=(pk, -1, last),
                        disabled=page <= 1, width="stretch")
        mid_col.markdown(f"<div style='text-align:center'>Trang <b>{page}</b> / {last} · sản phẩm "
                         f"{start + 1}–{start + len(chunk)} / {total}</div>", unsafe_allow_html=True)
        next_col.button("Sau →", key=f"{pk}_next", on_click=_go_page, args=(pk, 1, last),
                        disabled=page >= last, width="stretch")