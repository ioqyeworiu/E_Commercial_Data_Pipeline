"""Builder biểu đồ Plotly. Mỗi biểu đồ một đơn vị đo, không dùng 2 trục Y."""
from __future__ import annotations

from typing import Sequence

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from core import theme
from core.thresholds import Threshold, level

PLOT_CONFIG = {"displayModeBar": False}   # thanh công cụ đè lên biểu đồ ; kéo để phóng to, nhấp đúp để trả lại


def fig(height: int = 280, **layout) -> go.Figure:
    f = go.Figure()
    f.update_layout(template=theme.template_name(), height=height, **layout)
    return f


def show(f: go.Figure, key: str) -> None:
    st.plotly_chart(f, theme=None, config=PLOT_CONFIG, key=key, width="stretch")


def _time_axis(f: go.Figure, times: pd.Series) -> None:
    multi_day = (times.iloc[-1] - times.iloc[0]) > pd.Timedelta(hours=25)
    f.update_xaxes(tickformat="%d/%m" if multi_day else "%H:%M", hoverformat="%d/%m %H:%M:%S")


def threshold_lines(f: go.Figure, th: Threshold) -> None:
    """Đường ngưỡng mảnh, có nhãn chữ để không chỉ dựa vào màu."""
    t = theme.tokens()
    for value, color, text in ((th.warning, theme.STATUS["warning"], "Cần lưu ý"),
                               (th.critical, theme.STATUS["critical"], "Nghiêm trọng")):
        f.add_hline(y=value, line=dict(color=color, width=1, dash="dash"), layer="below",
                    annotation_text=f"{text} {value:g}{th.unit}", annotation_position="top left",
                    annotation_font=dict(size=11, color=t.ink2))


def area(df: pd.DataFrame, col: str, name: str, *, unit: str = "%", th: Threshold | None = None,
         y_max: float | None = None, height: int = 260) -> go.Figure:
    """Một chỉ số theo thời gian: đường xanh, nền tô nhạt, kèm đường ngưỡng."""
    t = theme.tokens()
    f = fig(height=height, showlegend=False)
    f.add_scatter(x=df["time"], y=df[col], name=name, mode="lines", line=dict(color=t.primary, width=2),
                  fill="tozeroy", fillcolor=theme.rgba(t.primary, 0.10),
                  hovertemplate=f"%{{y:.1f}}{unit}<extra>{name}</extra>")
    if th is not None:
        threshold_lines(f, th)
    top = y_max
    if top is None:
        top = max(float(df[col].max()), th.warning if th else 0) * 1.15
    f.update_yaxes(range=[0, top], ticksuffix=unit if unit == "%" else "")
    _time_axis(f, df["time"])
    return f


def lines(df: pd.DataFrame, series: Sequence[tuple[str, str]], *, unit: str, height: int = 260) -> go.Figure:
    """Hai chuỗi cùng đơn vị: xanh và cam, có chú giải."""
    t = theme.tokens()
    f = fig(height=height)
    for (col, name), color in zip(series, (t.primary, t.secondary)):
        f.add_scatter(x=df["time"], y=df[col], name=name, mode="lines", line=dict(color=color, width=2),
                      hovertemplate=f"%{{y:.1f}} {unit}")
    f.update_yaxes(rangemode="tozero")
    _time_axis(f, df["time"])
    return f


def ram_stack(df: pd.DataFrame, total_gb: float, height: int = 300) -> go.Figure:
    """RAM = đang dùng (xanh, phần cần nhìn) + cache (xanh nhạt) + trống (xám)."""
    t = theme.tokens()
    f = fig(height=height)
    for col, name, color in (("ram_used_gb", "Đang dùng", t.primary), ("ram_cache_gb", "Cache", t.primary_soft),
                             ("ram_free_gb", "Trống", t.neutral)):
        f.add_scatter(x=df["time"], y=df[col], name=name, mode="lines", stackgroup="ram",
                      line=dict(color=t.surface, width=1), fillcolor=color, hovertemplate="%{y:.1f} GB")
    f.update_yaxes(range=[0, total_gb], title_text="GB")
    _time_axis(f, df["time"])
    return f


def core_heatmap(df: pd.DataFrame, n_cores: int, height: int = 380) -> go.Figure:
    t = theme.tokens()
    scale = [[i / (len(t.heat) - 1), c] for i, c in enumerate(t.heat)]
    f = fig(height=height, hovermode="closest")
    f.add_heatmap(
        x=df["time"], y=[f"Core {c}" for c in range(n_cores)],
        z=[df[f"core_{c}"].round(1) for c in range(n_cores)],
        zmin=0, zmax=100, colorscale=scale, ygap=2,
        colorbar=dict(title=dict(text="%"), thickness=10, outlinewidth=0, tickfont=dict(color=t.muted)),
        hovertemplate="%{y} · %{x|%d/%m %H:%M}<br>%{z:.1f}%<extra></extra>",
    )
    f.update_yaxes(autorange="reversed", showgrid=False)
    _time_axis(f, df["time"])
    return f


def usage_bars(names: Sequence[str], values: Sequence[float], th: Threshold, *, text: Sequence[str],
               height: int | None = None) -> go.Figure:
    """Thanh ngang % so với giới hạn. Trong ngưỡng = xanh ; vượt ngưỡng đổi màu cảnh báo, nhãn ghi rõ mức."""
    t = theme.tokens()
    levels = [level(v, th) for v in values]
    colors = [theme.STATUS[lv] if lv else t.primary for lv in levels]
    suffix = {None: "", "warning": " ⚠ lưu ý", "critical": " ⛔ nguy cấp"}
    labels = [f"{txt}{suffix[lv]}" for txt, lv in zip(text, levels)]
    f = fig(height=height or max(200, 38 * len(names) + 50), showlegend=False, hovermode="closest")
    # nền xám = 100% giới hạn
    f.add_bar(y=list(names), x=[100] * len(names), orientation="h", marker_color=theme.rgba("#9aa4b2", 0.18),
              hoverinfo="skip", width=0.55)
    f.add_bar(y=list(names), x=list(values), orientation="h", marker_color=colors, width=0.55,
              customdata=labels, hovertemplate="%{y}: %{customdata}<extra></extra>")
    for name, label in zip(names, labels):
        f.add_annotation(x=103, y=name, text=label, showarrow=False, xanchor="left",
                         font=dict(size=12, color=t.ink2))
    f.update_layout(barmode="overlay", margin=dict(l=8, r=8, t=8, b=8))
    f.update_xaxes(range=[0, 215], visible=False)
    f.update_yaxes(autorange="reversed", showgrid=False, tickfont=dict(color=t.ink2))
    return f


def small_multiples(df: pd.DataFrame, group: str, col: str, th: Threshold, *, cols: int = 4,
                    row_height: int = 170) -> go.Figure:
    """Mỗi container một ô, cùng thang 0-100% để so sánh được."""
    t = theme.tokens()
    names = list(dict.fromkeys(df[group]))
    rows = (len(names) + cols - 1) // cols
    f = make_subplots(rows=rows, cols=cols, subplot_titles=names, shared_yaxes=True,
                      vertical_spacing=0.18 if rows > 1 else 0.1, horizontal_spacing=0.03)
    f.update_layout(template=theme.template_name(), height=row_height * rows + 40, showlegend=False,
                    hovermode="closest", margin=dict(l=8, r=8, t=32, b=8))
    for i, name in enumerate(names):
        g = df[df[group] == name]
        r, c = divmod(i, cols)
        f.add_scatter(x=g["time"], y=g[col], mode="lines", line=dict(color=t.primary, width=1.8),
                      fill="tozeroy", fillcolor=theme.rgba(t.primary, 0.10), name=name,
                      hovertemplate="%{x|%d/%m %H:%M}<br>%{y:.1f}%<extra></extra>", row=r + 1, col=c + 1)
        f.add_hline(y=th.warning, line=dict(color=theme.STATUS["warning"], width=1, dash="dash"),
                    layer="below", row=r + 1, col=c + 1)
    f.update_annotations(font=dict(size=12, color=t.ink2))
    f.update_yaxes(range=[0, 105], ticksuffix="%", gridcolor=t.grid, zeroline=False)
    _time_axis(f, df["time"].sort_values())
    f.update_xaxes(showgrid=False, linecolor=t.axis, nticks=4)
    return f
