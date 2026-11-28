"""Bảng màu và template Plotly (rút gọn từ src/python/dashboard/core/theme.py).

Quy ước ý nghĩa màu:
  xanh  = chỉ số đang được nhấn          xám = bối cảnh (phần trống, phần không cần nhìn)
  cam   = chuỗi thứ hai (ghi / gửi)      vàng = cần lưu ý, đỏ = nghiêm trọng (luôn kèm nhãn)
"""
from __future__ import annotations

from dataclasses import dataclass

import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st

FONT_FAMILY = '"Inter", system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif'


@dataclass(frozen=True)
class Tokens:
    mode: str
    surface: str
    plane: str
    ink: str
    ink2: str
    muted: str
    grid: str
    axis: str
    border: str
    neutral: str
    accent_bg: str
    accent_ink: str
    subtle: str
    shadow: str
    primary: str       # chỉ số được nhấn
    secondary: str     # chuỗi thứ hai
    primary_soft: str  # cùng sắc xanh, nhạt hơn (vd. cache)
    heat: tuple[str, ...]   # thang tuần tự một sắc: thấp -> cao


LIGHT = Tokens(
    mode="light", surface="#ffffff", plane="#f9fafb", ink="#1f2937", ink2="#4b5563", muted="#6b7280",
    grid="#eef0f3", axis="#d1d5db", border="#e5e7eb", neutral="#bcc5d1", accent_bg="#eef4fe",
    accent_ink="#1c5cab", subtle="#f8fafc",
    shadow="0 1px 2px rgba(16,24,40,0.04), 0 1px 3px rgba(16,24,40,0.06)",
    primary="#2a78d6", secondary="#eb6834", primary_soft="#86b6ef",
    heat=("#eef4fe", "#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"),
)

DARK = Tokens(
    mode="dark", surface="#1a1a19", plane="#0d0d0d", ink="#f0efec", ink2="#c3c2b7", muted="#898781",
    grid="#2c2c2a", axis="#383835", border="rgba(255,255,255,0.10)", neutral="#5f5e59", accent_bg="#1c2b40",
    accent_ink="#86b6ef", subtle="#222220", shadow="none",
    primary="#3987e5", secondary="#d95926", primary_soft="#1c5cab",
    heat=("#1f2630", "#0d366b", "#184f95", "#256abf", "#3987e5", "#6da7ec", "#9ec5f4", "#cde2fb"),
)

STATUS = {"good": "#0ca30c", "warning": "#fab219", "critical": "#d03b3b"}


def current_mode() -> str:
    try:
        mode = st.context.theme.type
    except Exception:
        mode = None
    return "dark" if mode == "dark" else "light"


def tokens() -> Tokens:
    return DARK if current_mode() == "dark" else LIGHT


def rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = (int(h[i:i + 2], 16) for i in (0, 2, 4))
    return f"rgba({r},{g},{b},{alpha})"


def _template(t: Tokens) -> go.layout.Template:
    axis = dict(
        gridcolor=t.grid, gridwidth=1, linecolor=t.axis, zeroline=False, ticks="",
        tickfont=dict(color=t.muted, size=12), title=dict(font=dict(color=t.ink2, size=12), standoff=8),
        automargin=True, showspikes=False,
    )
    tpl = go.layout.Template()
    tpl.layout = go.Layout(
        font=dict(family=FONT_FAMILY, color=t.ink2, size=13),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        colorway=[t.primary, t.secondary],
        separators=",.",
        margin=dict(l=8, r=16, t=32, b=8),
        xaxis=dict(axis, showgrid=False, showline=True),
        yaxis=dict(axis, showgrid=True, showline=False),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0,
                    font=dict(color=t.ink2, size=12), bgcolor="rgba(0,0,0,0)", title=dict(text="")),
        hoverlabel=dict(bgcolor=t.surface, bordercolor=t.border,
                        font=dict(color=t.ink, family=FONT_FAMILY, size=13)),
        barcornerradius=4,
        hovermode="x unified",
    )
    return tpl


pio.templates["tech_light"] = _template(LIGHT)
pio.templates["tech_dark"] = _template(DARK)


def template_name() -> str:
    return "tech_dark" if current_mode() == "dark" else "tech_light"
