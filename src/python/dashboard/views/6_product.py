"""Dashboard 6: Sản phẩm, bản mới theo wireframe (06_product.sql, [6.1]-[6.6]).

Bố cục (số thứ tự hiển thị tự đánh từ trên xuống bằng components.next_no):
  Đang lên | Nhóm A theo danh mục  →  Danh sách (3 tab, chung một số)  →  chi tiết một sản phẩm:
  hồ sơ + chỉ số  →  số bán theo ngày | phân bố sao  →  nhật ký đổi giá.
Đã bỏ so với bản cũ: [6.7] lịch sử thuộc tính, [6.8] hiệu ứng ngày sale (cùng các cột phụ của bảng).
"""
import html
from functools import partial

import pandas as pd
import streamlit as st

from core import charts as C
from core import filters, theme
from core.components import legend
from core.components import (card, card_header, card_title, color_sign, data_expander, fmt_count, fmt_num, fmt_pct, fmt_vnd,
                             growth_delta, highlight_over, kpi, missing, next_no, page_header, section, table)
from core.queries import run

page_header(6, "Sản phẩm", intro=False)
flt = filters.filter_bar(dates=True, category=True)
t = theme.tokens()
cat = flt["category_l1"]


def valid_star(df):
    """Sao chỉ hợp lệ trong [1, 5]; ngoài khoảng đó là dữ liệu sai -> NaN (bảng/thẻ hiện '—')."""
    if "avg_star" not in df.columns:
        return df
    df = df.copy()
    s = pd.to_numeric(df["avg_star"], errors="coerce")
    df["avg_star"] = s.mask(~s.between(1, 5))
    return df


def star_txt(v) -> str:
    """Đúng 2 chữ số thập phân, hoặc '—' nếu không nằm trong 1–5."""
    try:
        v = float(v)
    except (TypeError, ValueError):
        return "—"
    return f"{v:.2f} ★" if 1 <= v <= 5 else "—"


def _short(s, n: int = 36) -> str:
    s = str(s)
    return s if len(s) <= n else s[: n - 1] + "…"


def _derived_card(key: str, title: str, qid: str):
    """Mở một khung card có tiêu đề tự đặt cho biểu đồ dựng từ kết quả của truy vấn `qid`; trả về (container, df | None)."""
    box = st.container(border=True, key=key)
    with box:
        card_title(title)
        try:
            df = run(qid, flt)
        except Exception as exc:
            df = None
            st.error(f"Không chạy được truy vấn [{qid}]: {exc}")
        if df is not None and df.empty:
            st.info("Không có dữ liệu trong bộ lọc hiện tại.")
            df = None
    return box, df


# ---------------------------------------------------------------------------------------------------
# Tổng quan thị trường: ① đang lên | ② nhóm A theo danh mục
# ---------------------------------------------------------------------------------------------------
left, right = st.columns(2)

with left:
    box, df = _derived_card("card-rising", "Đang lên: tăng trưởng 7 ngày", "6.2")
    with box:
        if df is not None:
            d = df.nlargest(7, "growth_7d_pct")
            d = d.assign(short_title=d.title.map(_short))
            f = C.bar_h(d, "short_title", "growth_7d_pct", height=max(220, 40 * len(d) + 40),
                        color=[t.series[0] if i < 3 else t.neutral for i in range(len(d))],
                        text=[f"▲ {fmt_num(g, 0)}% · {fmt_count(u)}" for g, u in zip(d.growth_7d_pct, d.units_last_7d)],
                        hover="<b>%{y}</b>: %{x:,.0f}% so với 7 ngày trước<extra></extra>")
            f.update_xaxes(showgrid=False, showticklabels=False)
            C.pad_x(f, d.growth_7d_pct, pad=0.45)
            C.show(f, "c_rising")
            legend([(t.series[0], "Top 3"), (t.neutral, "Còn lại")])

with right:
    box, df = _derived_card("card-group-a", "Nhóm A theo danh mục cấp 1", "6.1")
    with box:
        if df is not None:
            a = df[df.abc_class == "A"].groupby("category_level_1").size().sort_values(ascending=False)
            if a.empty:
                st.info("Không có sản phẩm nhóm A trong bộ lọc hiện tại.")
            else:
                pct = a / a.sum() * 100
                f = C.bar_h(pd.DataFrame({"cat": a.index, "n": a.values}), "cat", "n",
                            height=max(220, 40 * len(a) + 40),
                            color=[t.series[0] if i < 3 else t.neutral for i in range(len(a))],
                            text=[f"{fmt_num(n)} · {fmt_pct(p, 0)}" for n, p in zip(a.values, pct)],
                            hover="<b>%{y}</b>: %{x:,.0f} sản phẩm nhóm A<extra></extra>")
                f.update_xaxes(showgrid=False, showticklabels=False)
                C.pad_x(f, a.values, pad=0.35)
                C.show(f, "c_group_a")
                legend([(t.series[0], "Top 3"), (t.neutral, "Còn lại")])

# ---------------------------------------------------------------------------------------------------
# ③ Danh sách [6.1] [6.2] [6.3]: chọn một dòng để mở chi tiết bên dưới
# ---------------------------------------------------------------------------------------------------
section("Danh sách sản phẩm", "")
list_no = next_no()   # 3 tab cùng một vị trí nên dùng chung một số
tab1, tab2, tab3 = st.tabs([":material/trophy: Bán chạy nhất", ":material/trending_up: Đang lên",
                            ":material/warning: Doanh thu cao nhưng bị chê"])


def _product_table(qid: str, spec: dict, style=None, subtitle: str | None = None):
    with card(qid, flt, subtitle=subtitle, no=list_no) as df:
        if df is not None:
            df = valid_star(df)
            key = f"t{qid.replace('.', '')}_{cat or 'all'}"
            table(df, spec, key=key, on_select=partial(filters.pick_product, key, list(df.product_id)),
                  style=style, height=min(38 + 35 * len(df), 460))


with tab1:
    _product_table("6.1", {
        "revenue_rank": ("#", "int"), "title": ("Sản phẩm", "text"), "category_level_1": ("Danh mục", "text"),
        "brand_name": ("Thương hiệu", "text"), "current_sell_price": ("Giá hiện tại", "vnd"),
        "current_discount_pct": ("% giảm", "pct"), "units_sold_total": ("Số bán", "int"),
        "revenue_total": ("Doanh thu", "vndc"), "cum_share_pct": ("% DT lũy kế", "pct"),
        "abc_class": ("ABC", "text"), "sales_trend": ("Xu hướng", "text"), "avg_star": ("Sao TB", "star"),
    })
with tab2:
    _product_table("6.2", {
        "title": ("Sản phẩm", "text"), "category_level_1": ("Danh mục", "text"), "brand_name": ("Thương hiệu", "text"),
        "units_prev_7d": ("Bán 7 ngày trước", "int"), "units_last_7d": ("Bán 7 ngày gần nhất", "int"),
        "growth_7d_pct": ("Tăng trưởng 7 ngày", "pct_signed"), "current_sell_price": ("Giá hiện tại", "vnd"),
        "current_discount_pct": ("% giảm", "pct"), "avg_star": ("Sao TB", "star"), "as_of_date": ("Tính tới", "date"),
    }, style=lambda s: color_sign(s, ["growth_7d_pct"]))
with tab3:
    _product_table("6.3", {
        "title": ("Sản phẩm", "text"), "category_level_1": ("Danh mục", "text"), "brand_name": ("Thương hiệu", "text"),
        "revenue_total": ("Doanh thu", "vndc"), "revenue_rank": ("Hạng DT", "int"),
        "n_rated_reviews": ("Review có sao", "int"), "avg_star": ("Sao TB", "star"),
        "negative_pct": ("% tiêu cực", "pct"), "negative_reviews": ("Review 1–2 sao", "int"),
    }, style=lambda s: highlight_over(s, "negative_pct", 15))
    legend([(theme.STATUS["critical"], "% tiêu cực ≥ 15%")])

# ---------------------------------------------------------------------------------------------------
# Chi tiết một sản phẩm
# ---------------------------------------------------------------------------------------------------
section("Chi tiết một sản phẩm", "")
with st.container(border=True, key="card-picker"):
    filters.product_picker()
flt = filters.current()
pid = flt["product_id"]
if pid is None:
    st.info("Chưa chọn sản phẩm.")
    st.stop()

# ---- ④ hồ sơ sản phẩm [6.4]: tiêu đề + 7 chỉ số
sc = None
with st.container(border=True, key="card-6-4"):
    card_header("6.4")
    try:
        sc = run("6.4", flt)
    except Exception as exc:
        st.error(f"Không chạy được truy vấn [6.4]: {exc}")
    if sc is not None and sc.empty:
        st.info(f"Không có sản phẩm {pid} trong mart_product_scorecard.")
        sc = None
    elif sc is not None:
        sc = valid_star(sc)
        r = sc.iloc[0]

        def bench(col: str, fmt) -> str | None:
            """So với trung bình danh mục: chỉ hiện khi 6.4 có trả cột `cat_*` tương ứng (xem ghi chú cuối file)."""
            return f"TB danh mục: {fmt(r[col])}" if col in sc.columns and not missing(r[col]) else None

        pills = [f"<span class='pill'>Nhóm {html.escape(str(r.abc_class))}</span>",
                 f"<span class='pill'>Xu hướng: {html.escape(str(r.sales_trend))}</span>",
                 f"<span class='pill'>Phân khúc {html.escape(str(r.price_band).split('. ', 1)[-1])}</span>"]
        if r.seller_is_official:
            pills.insert(0, "<span class='pill official'>Official</span>")
        meta = " · ".join(html.escape(str(x)) for x in (r.category_path, r.brand_name, r.seller_name) if x)
        st.markdown(f"<div class='prod-title'>{html.escape(str(r.title))}</div>"
                    f"<div class='prod-meta'>ID {int(r.product_id)} · {meta}</div>"
                    f"<div style='margin:.35rem 0 .6rem 0'>{''.join(pills)}</div>",
                    unsafe_allow_html=True)

        neg = r.negative_pct
        neg_high = not missing(neg) and neg >= 15
        disc = f"−{fmt_pct(r.current_discount_pct, 0)} so với giá gốc {fmt_vnd(r.current_list_price)}" \
            if not missing(r.current_discount_pct) and r.current_discount_pct > 0 else None
        c = st.columns(5)   # 5 thẻ đồng đều: nhãn + số, không chú thích nhỏ bên dưới
        kpi(c[0], "Giá hiện tại", fmt_vnd(r.current_sell_price), icon="sell",
            help=f"Thấp nhất {fmt_vnd(r.min_sell_price)} · cao nhất {fmt_vnd(r.max_sell_price)} · TB {fmt_vnd(r.avg_sell_price)}"
                 + (f" · {bench('cat_avg_sell_price', fmt_vnd)}" if bench("cat_avg_sell_price", fmt_vnd) else ""))
        kpi(c[1], "Doanh thu toàn kỳ", fmt_vnd(r.revenue_total), icon="payments",
            help=f"Hạng #{fmt_num(r.revenue_rank)} · tính tới hết sản phẩm này, top sản phẩm tạo {fmt_pct(r.revenue_cum_share_pct)} doanh thu")
        kpi(c[2], "Số bán toàn kỳ", fmt_count(r.units_sold_total), icon="shopping_bag",
            help=f"TB {fmt_num(r.avg_daily_units, 1)} / ngày · lũy kế \"đã bán\" trên Tiki: {fmt_count(r.sold_cum_latest)}")
        kpi(c[3], "Sao TB từ review", star_txt(r.avg_star), icon="reviews",
            help=f"{fmt_count(r.n_rated_reviews)} review có sao"
                 + (f" · {bench('cat_avg_star', star_txt)}" if bench("cat_avg_star", star_txt) else ""))
        kpi(c[4], "% review tiêu cực", fmt_pct(neg), icon="thumb_down",
            help="Review 1–2 sao / review có sao. Ngưỡng cảnh báo 15%."
                 + (f" · {bench('cat_negative_pct', fmt_pct)}" if bench("cat_negative_pct", fmt_pct) else ""))
        data_expander("6.4", sc.T.reset_index().set_axis(["Cột", "Giá trị"], axis=1).astype(str))

# ---- ⑤ giá & số bán theo ngày [6.5]  |  ⑥ phân bố sao (từ 6.4)
left, right = st.columns([1.9, 1])
with left:
    with st.container(border=True, key="card-sales-daily"):
        card_title("Số bán theo ngày")
        try:
            df = run("6.5", flt)
        except Exception as exc:
            df = None
            st.error(f"Không chạy được truy vấn [6.5]: {exc}")
        if df is not None and df.empty:
            st.info("Không có dữ liệu trong khoảng ngày đang chọn.")
        elif df is not None:
            x = pd.to_datetime(df.full_date)
            f = C.fig(height=420)
            f.add_bar(x=x, y=df.units_sold_est, name="Số bán", marker_color=t.seq[3], showlegend=False,
                      customdata=df[["revenue_est", "close_sell_price"]],
                      hovertemplate="Số bán: %{y:,.0f}<br>Doanh thu: %{customdata[0]:,.0f} ₫"
                                    "<br>Giá bán: %{customdata[1]:,.0f} ₫<extra></extra>")
            f.update_yaxes(title_text="Số bán ước tính / ngày")
            C.mark_sale_days(f, x)
            C.date_axis(f)
            if x.nunique() <= 14:   # ít ngày: mỗi ngày đúng một nhãn, không lặp "10/12, 10/12, 11/12..."
                days = sorted(x.unique())
                f.update_xaxes(tickmode="array", tickvals=days, ticktext=[pd.Timestamp(d).strftime("%d/%m") for d in days])
            C.show(f, "c65")
            legend([(t.seq[3], "Số bán ước tính"), (theme.rgba(t.sale, 0.25), "Vùng nền cam = ngày sale")])

with right:
    with st.container(border=True, key="card-stars"):
        card_title("Phân bố sao của review")
        if sc is None or not sc.iloc[0].n_rated_reviews:
            st.info("Sản phẩm chưa có review có sao.")
        else:
            r = sc.iloc[0]
            st.caption(f"{fmt_count(r.n_rated_reviews)} review có sao · TB {star_txt(r.avg_star)}")
            stars = pd.DataFrame({"s": [5, 4, 3, 2, 1], "n": [r.star_5, r.star_4, r.star_3, r.star_2, r.star_1]})
            stars["pct"] = stars.n / stars.n.sum() * 100
            star_color = {5: t.series[0], 4: t.seq[2], 3: t.neutral, 2: t.red_seq[1], 1: t.red_seq[3]}
            stars["label"] = stars.s.map(lambda s: f"{s} ★")
            f = C.bar_h(stars, "label", "pct", color=[star_color[s] for s in stars.s], height=300,
                        text=[f"{fmt_pct(p)} · {fmt_num(n)}" for p, n in zip(stars.pct, stars.n)],
                        hover="<b>%{y}</b>: %{x:,.1f}% review<extra></extra>")
            f.update_xaxes(ticksuffix="%", showgrid=False, showticklabels=False)
            C.pad_x(f, stars.pct, pad=0.35)
            C.show(f, "c64stars")
            legend([(t.series[0], "Hài lòng (4–5 ★)"), (t.neutral, "Trung tính (3 ★)"), (t.red_seq[2], "Không hài lòng (1–2 ★)")])

# ---- ⑦ nhật ký đổi giá [6.6]
with card("6.6", flt) as df:
    if df is not None:
        d = df.copy()
        d["flag"] = d.is_list_price_inflated.map(lambda b: "⚠ giảm giá ảo" if b else "")
        d["dir"] = d.direction.map({"up": "↑ tăng", "down": "↓ giảm"}).fillna(d.direction)
        bg = "rgba(208,59,59,0.12)" if t.mode == "light" else "rgba(208,59,59,0.22)"
        flags = d.is_list_price_inflated.tolist()

        def _rows(sty):
            return sty.apply(lambda row: [f"background-color: {bg}" if flags[row.name] else "" for _ in row], axis=1)

        table(d, {
            "changed_at": ("Thời điểm", "datetime"), "dir": ("Chiều", "text"),
            "old_sell_price": ("Giá cũ", "vnd"), "new_sell_price": ("Giá mới", "vnd"),
            "change_pct": ("% đổi", "pct_signed"), "old_list_price": ("Giá gốc cũ", "vnd"),
            "new_list_price": ("Giá gốc mới", "vnd"), "new_discount_pct": ("% giảm mới", "num1"),
            "old_price_held_hours": ("Giá cũ giữ (giờ)", "num1"), "flag": ("Cờ", "text"),
        }, style=lambda s: color_sign(_rows(s), ["change_pct"]), height=min(38 + 35 * len(d), 420))
        legend([(bg, "Dòng nền đỏ = nghi giảm giá ảo")])

# ---------------------------------------------------------------------------------------------------
# Ghi chú triển khai
#  - ② dựng từ kết quả [6.1]: nếu 6.1 chỉ trả top N sản phẩm thì số "nhóm A" sẽ thiếu; khi đó nên thêm truy vấn
#    [6.9] (đếm sản phẩm nhóm A theo category_level_1 từ mart_product_scorecard) và gọi run("6.9", flt) thay thế.
#  - Các tile "TB danh mục" cần 6.4 trả thêm cat_avg_sell_price, cat_avg_star, cat_negative_pct; thiếu cột thì tự ẩn.
#  - Đã bỏ [6.7] và [6.8]: có thể xoá khỏi 06_product.sql và core/queries nếu không trang nào khác dùng.
# ---------------------------------------------------------------------------------------------------