"""Thành phần giao diện dùng chung: định dạng số, card biểu đồ, bảng, thẻ KPI, CSS."""
from __future__ import annotations

import contextlib
import html
import math
from contextlib import contextmanager
from typing import Any, Callable, Iterator

import pandas as pd
import streamlit as st

from core import theme
from core.queries import run
from core.sql_catalog import catalog

DASH = "—"


# ---------------------------------------------------------------------------------------------------
# Định dạng số kiểu Việt Nam (1.234.567 ; 12,5%)
# ---------------------------------------------------------------------------------------------------
_SWAP = str.maketrans({",": ".", ".": ","})


def missing(x: Any) -> bool:
    if x is None:
        return True
    try:
        return bool(pd.isna(x))
    except (TypeError, ValueError):
        return False


def fmt_num(x: Any, d: int = 0) -> str:
    if missing(x):
        return DASH
    return f"{float(x):,.{d}f}".translate(_SWAP)


def fmt_pct(x: Any, d: int = 1, signed: bool = False) -> str:
    if missing(x):
        return DASH
    s = f"{float(x):+,.{d}f}" if signed else f"{float(x):,.{d}f}"
    return s.translate(_SWAP) + "%"


MONEY_UNITS = ((1e12, "nghìn tỷ"), (1e9, "tỷ"), (1e6, "tr"), (1e3, "k"))


def fmt_vnd(x: Any, d: int | None = None) -> str:
    """Số tiền rút gọn: 6,63 nghìn tỷ ₫ · 1,25 tỷ ₫ · 3,4 tr ₫ · 125.000 ₫."""
    if missing(x):
        return DASH
    x = float(x)
    for factor, unit in MONEY_UNITS[:3]:
        if abs(x) >= factor:
            v = x / factor
            digits = d if d is not None else (2 if abs(v) < 100 else 1)
            return f"{fmt_num(v, digits)} {unit} ₫"
    return f"{fmt_num(x, 0)} ₫"


def fmt_count(x: Any) -> str:
    """Số đếm lớn rút gọn: 12,3 tr · 456,7 k · 980."""
    if missing(x):
        return DASH
    x = float(x)
    if abs(x) >= 1e9:
        return f"{fmt_num(x / 1e9, 2)} tỷ"
    if abs(x) >= 1e6:
        return f"{fmt_num(x / 1e6, 2)} tr"
    if abs(x) >= 1e4:
        return f"{fmt_num(x / 1e3, 1)} k"
    return fmt_num(x, 0)


def money_scale(values) -> tuple[float, str]:
    """Hệ số chia + đơn vị cho trục tiền tệ, theo giá trị lớn nhất."""
    try:
        m = float(pd.Series(values).abs().max())
    except Exception:
        m = 0.0
    if not m or math.isnan(m):
        return 1.0, "₫"
    for factor, unit in ((1e12, "nghìn tỷ ₫"), (1e9, "tỷ ₫"), (1e6, "triệu ₫"), (1e3, "nghìn ₫")):
        if m >= factor * 0.95:
            return factor, unit
    return 1.0, "₫"


# ---------------------------------------------------------------------------------------------------
# CSS: theme trắng hiện đại, dịu mắt (màu lấy từ theme.tokens() nên đúng cho cả sáng lẫn tối)
# ---------------------------------------------------------------------------------------------------
PAGE_ICONS = {1: "monitoring", 2: "category", 3: "storefront", 4: "sell", 5: "reviews", 6: "inventory_2"}


def inject_css() -> None:
    t = theme.tokens()
    primary = t.series[0]
    good = theme.STATUS["good"]
    card = (f"background: {t.surface}; border: 1px solid {t.border} !important; border-radius: 16px !important; "
            f"box-shadow: {t.shadow};")
    st.markdown(
        f"""
        <style>
        /* ---- khung trang */
        .block-container, [data-testid="stMainBlockContainer"] {{ padding-top: 2.4rem; padding-bottom: 3rem; max-width: 1480px; }}
        header[data-testid="stHeader"] {{ background: {theme.rgba(t.plane, 0.85)};
                                          backdrop-filter: blur(8px); -webkit-backdrop-filter: blur(8px); }}
        .ms {{ font-family: "Material Symbols Rounded"; font-weight: normal; font-style: normal; line-height: 1;
               letter-spacing: normal; text-transform: none; white-space: nowrap; direction: ltr;
               font-feature-settings: "liga"; -webkit-font-feature-settings: "liga"; -webkit-font-smoothing: antialiased; }}

        /* ---- tiêu đề trang */
        .page-head {{ display: flex; gap: .9rem; align-items: flex-start; padding-bottom: 1rem; margin-bottom: .35rem;
                      border-bottom: 1px solid {t.border}; }}
        .page-icon {{ flex: 0 0 44px; height: 44px; border-radius: 12px; background: {t.accent_bg}; color: {primary};
                      display: flex; align-items: center; justify-content: center; }}
        .page-icon .ms {{ font-size: 26px; }}
        h1.page-title {{ font-size: 1.75rem; font-weight: 700; letter-spacing: -0.02em; line-height: 1.6;
                         margin: 0 0 .1rem 0; padding: .1rem 0 0 0; color: {t.ink}; overflow: visible; }}
        p.page-intro {{ color: {t.ink2}; font-size: .95rem; line-height: 1.55; margin: 0; max-width: 980px; }}

        /* ---- card biểu đồ + thanh bộ lọc */
        div[class*="st-key-card-"], div.st-key-filterbar {{ {card} padding: 1.15rem 1.25rem 1rem 1.25rem;
                                                            transition: box-shadow .18s ease; }}
        div[class*="st-key-card-"]:hover {{ box-shadow: {t.shadow_hover}; }}
        .card-head {{ display: flex; align-items: baseline; gap: .55rem; margin-bottom: .15rem; }}
        .card-head .qid {{ font-size: .72rem; font-weight: 650; color: {t.accent_ink}; background: {t.accent_bg};
                           border-radius: 999px; padding: 2px 9px; font-variant-numeric: tabular-nums; white-space: nowrap; }}
        .card-head .card-title {{ font-size: 1.04rem; font-weight: 650; color: {t.ink}; line-height: 1.5; letter-spacing: -0.01em; }}
        .card-sub {{ color: {t.ink2}; font-size: .86rem; line-height: 1.5; margin: 0 0 .4rem 0; }}
        .insight {{ display: flex; align-items: center; gap: .5rem; background: {t.accent_bg}; color: {t.accent_ink};
                    border-radius: 10px; padding: .45rem .75rem; font-size: .86rem; font-weight: 550; margin: .2rem 0 .1rem 0; }}
        .insight .ms {{ font-size: 18px; color: {primary}; }}

        /* ---- section */
        .section-title {{ display: flex; align-items: center; gap: .6rem; font-size: 1.15rem; font-weight: 700; line-height: 1.5;
                          letter-spacing: -0.01em; color: {t.ink}; margin: 1.4rem 0 .15rem 0; }}
        .section-title::before {{ content: ""; flex: 0 0 4px; height: 1.15em; border-radius: 2px; background: {primary}; }}
        .section-sub {{ color: {t.ink2}; font-size: .88rem; margin: 0 0 .55rem calc(4px + .6rem); }}

        /* ---- thẻ KPI */
        div[data-testid="stMetric"] {{ {card} padding: .95rem 1rem .9rem 1rem; min-height: 116px; }}
        div[data-testid="stMetric"] > div {{ padding: 0 !important; }}   /* bỏ lớp padding thứ hai của border=True */
        [data-testid="stMetricLabel"] .stMarkdownEllipsis {{ white-space: normal !important; overflow: visible !important;
                                                              height: auto !important; }}
        [data-testid="stMetricLabel"] p {{ display: flex !important; align-items: center; white-space: normal !important;
                                           line-height: 1.3; color: {t.ink2}; font-size: .85rem; font-weight: 500; }}
        [data-testid="stMetricLabel"] span[role="img"] {{
            display: inline-flex !important; align-items: center; justify-content: center; vertical-align: middle !important;
            flex: 0 0 26px; width: 26px; height: 26px; border-radius: 50%; background: {t.accent_bg}; color: {primary};
            font-size: 16px; margin-right: .5rem; }}
        [data-testid="stMetricValue"] {{ font-weight: 700; font-size: 1.5rem; letter-spacing: -0.02em;
                                         font-variant-numeric: tabular-nums; color: {t.ink}; margin-top: .2rem; }}
        div[class*="st-key-kpi-critical"] div[data-testid="stMetric"] {{ border-left: 4px solid {theme.STATUS["critical"]} !important; }}
        div[class*="st-key-kpi-serious"] div[data-testid="stMetric"] {{ border-left: 4px solid {theme.STATUS["serious"]} !important; }}
        div[class*="st-key-kpi-warning"] div[data-testid="stMetric"] {{ border-left: 4px solid {theme.STATUS["warning"]} !important; }}

        /* ---- expander "Xem bảng dữ liệu": nhẹ, không khung */
        [data-testid="stMain"] [data-testid="stExpander"] details {{ border: none; border-top: 1px solid {t.border};
                                                                    border-radius: 0; background: transparent; }}
        [data-testid="stMain"] [data-testid="stExpander"] summary {{ padding-left: .1rem; }}
        [data-testid="stMain"] [data-testid="stExpander"] summary p {{ color: {t.muted}; font-size: .85rem; }}
        [data-testid="stMain"] [data-testid="stExpander"] summary:hover p {{ color: {primary}; }}

        /* ---- tab, sidebar */
        [data-baseweb="tab-list"] button[aria-selected="true"] p {{ color: {primary}; font-weight: 650; }}
        [data-testid="stSidebarNav"] a[aria-current="page"], a[data-testid="stSidebarNavLink"][aria-current="page"] {{
            background: {t.accent_bg} !important; }}
        [data-testid="stSidebarNav"] a[aria-current="page"] span,
        a[data-testid="stSidebarNavLink"][aria-current="page"] span {{ color: {primary} !important; font-weight: 650; }}
        .side-card {{ border: 1px solid {t.border}; border-radius: 12px; background: {t.subtle}; padding: .7rem .85rem;
                      font-size: .82rem; line-height: 1.65; color: {t.ink2}; }}
        .side-card b {{ color: {t.ink}; font-weight: 600; }}
        .side-card .dot {{ display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: {good};
                           box-shadow: 0 0 0 3px {theme.rgba(good, 0.18)}; margin-right: .5rem; vertical-align: middle; }}
        .side-brand {{ font-weight: 700; font-size: .98rem; color: {t.ink}; letter-spacing: -0.01em; }}

        /* ---- trang sản phẩm */
        .pill {{ display: inline-block; font-size: .75rem; font-weight: 600; border-radius: 999px; padding: 2px 10px;
                 margin-right: 5px; background: {t.accent_bg}; color: {t.accent_ink}; }}
        .pill.official {{ color: #fff; background: {primary}; }}
        .prod-title {{ font-size: 1.25rem; font-weight: 700; letter-spacing: -0.01em; color: {t.ink}; margin: .15rem 0 .25rem 0; line-height: 1.4; }}
        .prod-meta {{ color: {t.ink2}; font-size: .9rem; margin-bottom: .2rem; }}
        .note {{ color: {t.muted}; font-size: .8rem; }}
        .legend {{ display: flex; flex-wrap: wrap; gap: .25rem 1.1rem; margin: .15rem 0 .35rem 0; font-size: .82rem; color: {t.ink2}; }}
        .legend span {{ display: inline-flex; align-items: center; gap: .4rem; }}
        .legend i {{ width: 11px; height: 11px; border-radius: 3px; display: inline-block; box-shadow: inset 0 0 0 1px rgba(0,0,0,.10); }}
        </style>
        """,
        unsafe_allow_html=True,
    )


# Streamlit 1.67 lưu theme người xem chọn ở localStorage["stActiveTheme-<đường dẫn lúc tải trang>-v2"]
# ("Light" | "Dark" | "System"); khi chưa chọn thì tự ghi "System" (= theo hệ điều hành). Script dưới đổi mặc định
# thành "Light" (hoặc lựa chọn người xem đã chọn ở trang khác, nhớ trong ecomThemePref) rồi tải lại trang đúng một
# lần nếu theme đang hiện bị sai.
_DEFAULT_LIGHT_JS = """
<script>
(() => {
  if (window.__ecomTheme) return;
  window.__ecomTheme = true;
  try {
    const ls = window.localStorage, ss = window.sessionStorage;
    const PREF = "ecomThemePref";
    const isThemeKey = (k) => typeof k === "string" && k.startsWith("stActiveTheme-") && k.endsWith("-v2");
    const orig = Storage.prototype.setItem;
    Storage.prototype.setItem = function (k, v) {
      try { if (this === ls && isThemeKey(k)) orig.call(ls, PREF, v); } catch (e) {}
      return orig.apply(this, arguments);
    };
    const key = "stActiveTheme-" + window.location.pathname + "-v2";
    const cur = ls.getItem(key), pref = ls.getItem(PREF);
    // Streamlit tự ghi "System" khi tải trang lần đầu: chỉ coi là lựa chọn của người xem nếu chính họ đã chọn
    // (khi đó ecomThemePref cũng là "System").
    if (cur !== null && (cur !== JSON.stringify("System") || pref === JSON.stringify("System"))) return;
    const want = pref || JSON.stringify("Light");
    if (cur === want) return;
    orig.call(ls, key, want);
    const mode = JSON.parse(want);
    const osDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    const wrong = (mode === "Light" && osDark) || (mode === "Dark" && !osDark);
    const flag = "ecomThemeReloaded:" + key;
    if (wrong && !ss.getItem(flag)) { ss.setItem(flag, "1"); window.location.reload(); }
  } catch (e) {}
})();
</script>
"""


def default_light_theme() -> None:
    """Mặc định giao diện sáng; người xem vẫn đổi được trong menu ⋮ > Settings. Gọi một lần, cuối sidebar."""
    st.html(_DEFAULT_LIGHT_JS, unsafe_allow_javascript=True)


# ---------------------------------------------------------------------------------------------------
# Tiêu đề trang / section
# ---------------------------------------------------------------------------------------------------
_SEQ = "_card_seq"


def next_no() -> str:
    """Số thứ tự card kế tiếp của trang đang vẽ, theo thứ tự từ trên xuống: "5.1", "5.2", ..."""
    s = st.session_state.get(_SEQ) or {"dash": 0, "n": 0}
    s["n"] += 1
    st.session_state[_SEQ] = s
    return f"{s['dash']}.{s['n']}"


def page_header(dashboard_no: int, title: str, *, intro: bool = True) -> None:
    """Tiêu đề trang. intro=False: ẩn dòng "Câu hỏi: ..." (mô tả lấy từ SQL catalog) dưới tiêu đề.

    Đồng thời đặt lại bộ đếm số thứ tự card của trang (xem next_no)."""
    st.session_state[_SEQ] = {"dash": dashboard_no, "n": 0}
    text = ""
    if intro:
        d = catalog().dashboards.get(dashboard_no)
        text = d.intro if d else ""
        if "Câu hỏi:" in text:
            text = "Câu hỏi: " + text.split("Câu hỏi:", 1)[1].strip()
    icon = PAGE_ICONS.get(dashboard_no, "monitoring")
    intro_html = f"<p class='page-intro'>{html.escape(text)}</p>" if text else ""
    st.markdown(
        f"<div class='page-head'><div class='page-icon'><span class='ms'>{icon}</span></div><div>"
        f"<h1 class='page-title'>{html.escape(title)}</h1>{intro_html}</div></div>",
        unsafe_allow_html=True,
    )


def insight(text: str) -> None:
    """Một dòng nêu ý chính của biểu đồ (nền xanh nhạt, icon bóng đèn), đặt ngay trên biểu đồ."""
    st.markdown(f"<div class='insight'><span class='ms'>lightbulb</span><span>{html.escape(text)}</span></div>",
                unsafe_allow_html=True)


def section(title: str, sub: str | None = None) -> None:
    body = f"<div class='section-title'>{html.escape(title)}</div>"
    if sub:
        body += f"<div class='section-sub'>{html.escape(sub)}</div>"
    st.markdown(body, unsafe_allow_html=True)


# ---------------------------------------------------------------------------------------------------
# Card biểu đồ
# ---------------------------------------------------------------------------------------------------
def _is_control_flow(exc: BaseException) -> bool:
    """st.rerun / st.stop / st.switch_page dùng exception riêng: không được nuốt."""
    return type(exc).__module__.startswith("streamlit") and type(exc).__name__.endswith(("Exception", "Error")) and \
        any(k in type(exc).__name__ for k in ("Rerun", "Stop", "ScriptControl"))


def card_header(qid: str, subtitle: str | None = None, *, no: str | None = None) -> None:
    """Tiêu đề card. Nhãn tròn hiện số thứ tự hiển thị của trang (no, mặc định tự đánh từ trên xuống), không phải mã truy vấn;
    mã truy vấn vẫn nằm trong tooltip (?)."""
    q = catalog()[qid]
    help_parts = []
    if q.notes:
        help_parts.append(q.notes)
    if q.chart_hint:
        help_parts.append(f"Gợi ý biểu đồ trong SQL: {q.chart_hint}")
    help_parts.append(f"Nguồn: `{q.source}` · truy vấn [{q.qid}]")
    st.markdown(
        f"<div class='card-head'><span class='qid'>{no or next_no()}</span>"
        f"<span class='card-title'>{html.escape(q.title)}</span></div>"
        + (f"<div class='card-sub'>{html.escape(subtitle)}</div>" if subtitle else ""),
        unsafe_allow_html=True,
        help="\n\n".join(help_parts),
    )


@contextmanager
def card(qid: str, flt: dict | None = None, *, subtitle: str | None = None, df: pd.DataFrame | None = None,
         table: bool = True, table_df: pd.DataFrame | None = None, border: bool = True, no: str | None = None
         ) -> Iterator[pd.DataFrame | None]:
    """Khung một biểu đồ: tiêu đề [x.y] lấy từ SQL, chạy truy vấn, empty state, bảng dữ liệu + CSV.

    with card("1.2", flt) as df:
        if df is not None:
            ...vẽ...
    """
    with st.container(border=border, key=f"card-{qid.replace('.', '-')}" if border else None):
        card_header(qid, subtitle, no=no)
        if df is None:
            try:
                df = run(qid, flt or {})
            except Exception as exc:  # lỗi kết nối / SQL: báo trong card, không làm sập cả trang
                st.error(f"Không chạy được truy vấn [{qid}]: {exc}")
                yield None
                return
        if df.empty:
            st.info("Không có dữ liệu cho bộ lọc đang chọn.", icon=":material/info:")
            yield None
            return
        try:
            yield df
        except Exception as exc:
            if _is_control_flow(exc):
                raise
            st.error(f"Lỗi khi vẽ [{qid}]: {exc}")
        if table:
            data_expander(qid, table_df if table_df is not None else df)


def legend(items: list[tuple[str, str]]) -> None:
    """Chú thích màu một dòng, đặt ngay dưới biểu đồ / bảng: legend([(màu, "ý nghĩa"), ...])."""
    body = "".join(f"<span><i style='background:{col}'></i>{html.escape(txt)}</span>" for col, txt in items)
    st.markdown(f"<div class='legend'>{body}</div>", unsafe_allow_html=True)


def card_title(title: str, *, no: str | None = None, help: str | None = None) -> None:
    """Tiêu đề cho card tự dựng (không gắn một truy vấn): cùng kiểu và cùng bộ đếm số thứ tự với card_header."""
    st.markdown(f"<div class='card-head'><span class='qid'>{no or next_no()}</span>"
                f"<span class='card-title'>{html.escape(title)}</span></div>", unsafe_allow_html=True, help=help)


def data_expander(qid: str, df: pd.DataFrame) -> None:
    with st.expander("Xem bảng dữ liệu", icon=":material/table:"):
        st.dataframe(df, hide_index=True, width="stretch", height=min(38 + 35 * len(df), 380))
        st.download_button(
            "Tải CSV", df.to_csv(index=False).encode("utf-8-sig"), file_name=f"dashboard_{qid}.csv",
            mime="text/csv", key=f"dl_{qid}", icon=":material/download:", on_click="ignore",
        )


# ---------------------------------------------------------------------------------------------------
# Thẻ KPI
# ---------------------------------------------------------------------------------------------------
def kpi(col, label: str, value: str, delta: str | None = None, *, help: str | None = None,
        delta_color: str = "normal", delta_desc: str | None = None, icon: str | None = None,
        accent: str | None = None) -> None:
    """Thẻ KPI. delta_color="off" -> delta chỉ là chú thích (xám, không mũi tên) ; "red" -> cảnh báo (đỏ, không mũi tên).

    icon: tên Material Symbol (vd. "payments"), hiện trong ô tròn xanh nhạt trước nhãn.
    accent: "critical" | "serious" | "warning" -> viền trái màu status (thẻ đếm mức rủi ro).
    """
    arrow = "auto" if delta_color in ("normal", "inverse") else "off"
    text = f":material/{icon}: {label}" if icon else label
    with col:
        box = st.container(key=f"kpi-{accent}-{abs(hash(label)) % 10**8}") if accent else contextlib.nullcontext()
        with box:
            st.metric(text, value, delta=delta, help=help, delta_color=delta_color, delta_arrow=arrow,
                      delta_description=delta_desc if delta else None, border=True)


def growth_delta(pct: Any) -> str | None:
    """% tăng trưởng có dấu cho delta của st.metric (mũi tên + màu theo dấu)."""
    return None if missing(pct) else fmt_pct(pct, 1, signed=True)


# ---------------------------------------------------------------------------------------------------
# Bảng có định dạng
# ---------------------------------------------------------------------------------------------------
# kind: text | int | num1 | num2 | vnd (đầy đủ) | vndc (rút gọn) | count | pct | pct_signed | share (thanh %) |
#       star | date | datetime | bool
def _formatter(kind: str) -> Callable[[Any], str] | None:
    return {
        "int": lambda v: fmt_num(v, 0),
        "num1": lambda v: fmt_num(v, 1),
        "num2": lambda v: fmt_num(v, 2),
        "vnd": lambda v: DASH if missing(v) else f"{fmt_num(v, 0)} ₫",
        "vndc": fmt_vnd,
        "count": fmt_count,
        "pct": lambda v: fmt_pct(v, 1),
        "pct_signed": lambda v: fmt_pct(v, 1, signed=True),
        "star": lambda v: DASH if missing(v) else f"{fmt_num(v, 2)} ★",
        "date": lambda v: DASH if missing(v) else pd.Timestamp(v).strftime("%d/%m/%Y"),
        "datetime": lambda v: DASH if missing(v) else pd.Timestamp(v).strftime("%d/%m/%Y %H:%M"),
        "bool": lambda v: "✓" if (not missing(v) and bool(v)) else "",
    }.get(kind)


def table(df: pd.DataFrame, spec: dict[str, tuple[str, str]], *, height: int | None = None, key: str | None = None,
          on_select: Any = "ignore", style: Callable | None = None, share_max: float | None = None):
    """Hiện bảng với nhãn tiếng Việt + định dạng số Việt Nam.

    spec: {cột: (nhãn, kind)} theo thứ tự hiển thị. Cột không có trong df bị bỏ qua.
    style: hàm nhận Styler, trả Styler (tô màu có điều kiện).
    """
    cols = [c for c in spec if c in df.columns]
    view = df[cols].reset_index(drop=True)
    fmt = {c: f for c in cols if (f := _formatter(spec[c][1])) is not None}
    sty = view.style.format(fmt, na_rep=DASH)
    if style is not None:
        sty = style(sty)
    cfg: dict[str, Any] = {}
    for c in cols:
        label, kind = spec[c]
        if kind == "share":
            top = share_max if share_max is not None else max(float(view[c].max() or 0), 1.0)
            cfg[c] = st.column_config.ProgressColumn(label, min_value=0.0, max_value=top, format="%.1f%%")
        else:
            cfg[c] = st.column_config.Column(label)
    kwargs: dict[str, Any] = dict(column_config=cfg, hide_index=True, width="stretch")
    if height is not None:
        kwargs["height"] = height
    if on_select != "ignore":
        kwargs.update(key=key, on_select=on_select, selection_mode="single-row")
    elif key:
        kwargs["key"] = key
    return st.dataframe(sty, **kwargs)


def color_sign(sty, cols: list[str]):
    """Chữ xanh khi > 0, đỏ khi < 0 (kèm dấu +/- trong giá trị, không chỉ dựa vào màu)."""
    t = theme.tokens()

    def _c(v):
        if missing(v):
            return ""
        return f"color: {t.good_text}" if v > 0 else (f"color: {theme.STATUS['critical']}" if v < 0 else "")

    cols = [c for c in cols if c in sty.data.columns]
    return sty.map(_c, subset=cols) if cols else sty


def highlight_over(sty, col: str, threshold: float):
    """Tô đỏ chữ khi giá trị >= ngưỡng (vd. % review tiêu cực)."""
    if col not in sty.data.columns:
        return sty
    return sty.map(lambda v: "" if missing(v) or v < threshold else f"color: {theme.STATUS['critical']}; font-weight: 600",
                   subset=[col])
