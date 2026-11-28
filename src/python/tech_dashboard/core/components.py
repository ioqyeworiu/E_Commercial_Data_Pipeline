"""Thành phần giao diện: định dạng số, CSS, tiêu đề trang, thẻ KPI, card, bảng cảnh báo, tự làm mới."""
from __future__ import annotations

import contextlib
import html
from contextlib import contextmanager
from typing import Callable, Iterator

import pandas as pd
import streamlit as st

from core import data_source as ds
from core import theme
from core.mock_data import local_time
from core.thresholds import LEVEL_ICON, LEVEL_LABEL, Threshold, level

_SWAP = str.maketrans({",": ".", ".": ","})


def fmt_num(x: float, d: int = 0) -> str:
    return f"{float(x):,.{d}f}".translate(_SWAP)


def fmt_pct(x: float, d: int = 1) -> str:
    return fmt_num(x, d) + "%"


def fmt_duration(seconds: float) -> str:
    s = int(seconds)
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m = s // 60
    if d:
        return f"{d} ngày {h} giờ"
    if h:
        return f"{h} giờ {m} phút"
    return f"{m} phút"


def selected_range() -> str:
    return st.session_state.get("range_key") or ds.DEFAULT_RANGE


# ---------------------------------------------------------------------------------------------------
# Tự làm mới: mỗi trang vẽ trong một fragment, chỉ phần đó chạy lại theo chu kỳ
# ---------------------------------------------------------------------------------------------------
def live(render: Callable[[int, str], None]) -> None:
    """render(now, range_key) được gọi lại theo chu kỳ chọn ở sidebar."""
    every = st.session_state.get("refresh_s", 10) if st.session_state.get("auto_refresh", True) else None

    @st.fragment(run_every=every)
    def _body() -> None:
        now = ds.now_ts()
        stamp = local_time([now])[0]
        mode = f"tự làm mới mỗi {every} giây" if every else "đã tắt tự làm mới"
        st.markdown(f"<div class='stamp'><span class='dot'></span>Cập nhật lúc {stamp:%H:%M:%S %d/%m/%Y} · {mode}</div>",
                    unsafe_allow_html=True)
        render(now, selected_range())

    _body()


# ---------------------------------------------------------------------------------------------------
# CSS (rút gọn từ src/python/dashboard/core/components.py)
# ---------------------------------------------------------------------------------------------------
def inject_css() -> None:
    t = theme.tokens()
    good = theme.STATUS["good"]
    card_css = (f"background: {t.surface}; border: 1px solid {t.border} !important; "
                f"border-radius: 16px !important; box-shadow: {t.shadow};")
    st.markdown(
        f"""
        <style>
        .block-container, [data-testid="stMainBlockContainer"] {{ padding-top: 3.8rem; padding-bottom: 3rem; max-width: 1480px; }}
        header[data-testid="stHeader"] {{ background: {theme.rgba(t.plane, 0.85)}; backdrop-filter: blur(8px); }}
        h1.page-title {{ font-size: 1.7rem; font-weight: 700; letter-spacing: -0.02em; margin: 0 0 .2rem 0; padding: 0; color: {t.ink}; }}
        p.page-intro {{ color: {t.ink2}; font-size: .95rem; margin: 0 0 .5rem 0; }}
        .stamp {{ color: {t.muted}; font-size: .82rem; margin-bottom: .2rem; }}
        .dot {{ display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: {good};
                box-shadow: 0 0 0 3px {theme.rgba(good, 0.18)}; margin-right: .55rem; vertical-align: middle; }}
        div[class*="st-key-card-"] {{ {card_css} padding: 1.05rem 1.2rem .8rem 1.2rem; }}
        .card-title {{ font-size: 1.02rem; font-weight: 650; color: {t.ink}; }}
        .card-sub {{ color: {t.ink2}; font-size: .85rem; margin: .1rem 0 .3rem 0; }}
        div[data-testid="stMetric"] {{ {card_css} padding: .85rem 1rem; }}
        [data-testid="stMetricValue"] {{ font-weight: 700; font-size: 1.5rem; font-variant-numeric: tabular-nums; color: {t.ink}; }}
        [data-testid="stMetricLabel"] p {{ color: {t.ink2}; font-size: .85rem; font-weight: 500; }}
        div[class*="st-key-kpi-warning"] div[data-testid="stMetric"] {{ border-left: 4px solid {theme.STATUS["warning"]} !important; }}
        div[class*="st-key-kpi-critical"] div[data-testid="stMetric"] {{ border-left: 4px solid {theme.STATUS["critical"]} !important; }}
        .side-card {{ border: 1px solid {t.border}; border-radius: 12px; background: {t.subtle}; padding: .7rem .85rem;
                      font-size: .82rem; line-height: 1.65; color: {t.ink2}; }}
        .side-card b {{ color: {t.ink}; }}
        </style>
        """,
        unsafe_allow_html=True,
    )


# Mặc định giao diện sáng (Streamlit tự nó theo hệ điều hành); người xem vẫn đổi được trong menu ⋮ > Settings.
# Chép từ src/python/dashboard/core/components.py.
_DEFAULT_LIGHT_JS = """
<script>
(() => {
  if (window.__techTheme) return;
  window.__techTheme = true;
  try {
    const ls = window.localStorage, ss = window.sessionStorage;
    const PREF = "techThemePref";
    const isThemeKey = (k) => typeof k === "string" && k.startsWith("stActiveTheme-") && k.endsWith("-v2");
    const orig = Storage.prototype.setItem;
    Storage.prototype.setItem = function (k, v) {
      try { if (this === ls && isThemeKey(k)) orig.call(ls, PREF, v); } catch (e) {}
      return orig.apply(this, arguments);
    };
    const key = "stActiveTheme-" + window.location.pathname + "-v2";
    const cur = ls.getItem(key), pref = ls.getItem(PREF);
    if (cur !== null && (cur !== JSON.stringify("System") || pref === JSON.stringify("System"))) return;
    const want = pref || JSON.stringify("Light");
    if (cur === want) return;
    orig.call(ls, key, want);
    const mode = JSON.parse(want);
    const osDark = window.matchMedia("(prefers-color-scheme: dark)").matches;
    const wrong = (mode === "Light" && osDark) || (mode === "Dark" && !osDark);
    const flag = "techThemeReloaded:" + key;
    if (wrong && !ss.getItem(flag)) { ss.setItem(flag, "1"); window.location.reload(); }
  } catch (e) {}
})();
</script>
"""


def default_light_theme() -> None:
    st.html(_DEFAULT_LIGHT_JS, unsafe_allow_javascript=True)


# ---------------------------------------------------------------------------------------------------
# Khối giao diện
# ---------------------------------------------------------------------------------------------------
def page_header(title: str, intro: str) -> None:
    st.markdown(f"<h1 class='page-title'>{html.escape(title)}</h1>"
                f"<p class='page-intro'>{html.escape(intro)}</p>", unsafe_allow_html=True)


@contextmanager
def card(key: str, title: str, sub: str | None = None) -> Iterator[None]:
    with st.container(border=True, key=f"card-{key}"):
        st.markdown(f"<div class='card-title'>{html.escape(title)}</div>"
                    + (f"<div class='card-sub'>{html.escape(sub)}</div>" if sub else ""),
                    unsafe_allow_html=True)
        yield


def kpi(col, key: str, label: str, value: str, *, note: str | None = None, current: float | None = None,
        th: Threshold | None = None, accent: str | None = None, spark: pd.Series | None = None,
        help: str | None = None) -> None:
    """Thẻ KPI. Có `th` thì viền trái và chú thích đổi theo mức cảnh báo (luôn kèm chữ)."""
    if th is not None and current is not None:
        accent = level(current, th)
        state = f"{LEVEL_ICON[accent]} {LEVEL_LABEL[accent]}"
        note = f"{state} · {note}" if note else state
    with col:
        box = st.container(key=f"kpi-{accent}-{key}") if accent else contextlib.nullcontext()
        with box:
            kwargs = {}
            if spark is not None:
                kwargs = dict(chart_data=[round(float(v), 2) for v in spark], chart_type="line")
            st.metric(label, value, delta=note, delta_color="off", delta_arrow="off", help=help,
                      border=True, **kwargs)


def alert_table(alerts: pd.DataFrame) -> None:
    if alerts.empty:
        st.success("Không có chỉ số nào vượt ngưỡng.", icon=":material/check_circle:")
        return
    view = pd.DataFrame({
        "Mức": [f"{LEVEL_ICON[lv]} {LEVEL_LABEL[lv]}" for lv in alerts["level"]],
        "Chỉ số": alerts["metric"],
        "Hiện tại": [f"{fmt_num(v, 1)} {u}" for v, u in zip(alerts["value"], alerts["unit"])],
        "Ngưỡng": [f"≥ {fmt_num(v)} {u}" for v, u in zip(alerts["threshold"], alerts["unit"])],
        "Vượt từ": ["hơn 1 giờ" if w else f"{s:%H:%M:%S}" for s, w in zip(alerts["since"], alerts["whole_window"])],
    })
    st.dataframe(view, hide_index=True, width="stretch")


def data_expander(df: pd.DataFrame, name: str) -> None:
    df = df.round({c: 2 for c in df.select_dtypes("number").columns})   # không đụng cột thời gian
    with st.expander("Xem bảng dữ liệu / tải CSV", icon=":material/table:"):
        st.dataframe(df, hide_index=True, width="stretch", height=320)
        st.download_button("Tải CSV", df.to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"{name}.csv", mime="text/csv", key=f"dl_{name}",
                           icon=":material/download:", on_click="ignore")
