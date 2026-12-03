"""Style biểu đồ dùng chung cho benchmark (PNG tĩnh nhúng vào markdown).
Palette tham chiếu của skill dataviz (light mode), thứ tự slot cố định, không xoay vòng:
  slot 1 xanh = dữ liệu giả lập / kết quả đo ; slot 2 cam = seed thật / đối chứng.
Một trục y cho mỗi biểu đồ ; lưới mảnh ; chữ dùng mực chữ, không dùng màu chuỗi."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
INK, INK2, GRID, AXIS, SURFACE = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
SEQ = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
STATUS = {"good": "#0aac23", "warning": "#fbb315", "serious": "#f18a59", "critical": "#dc3c3d"}

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "font.family": "DejaVu Sans", "font.size": 10, "text.color": INK,
    "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "axes.titlesize": 12, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "axes.titlecolor": INK, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "xtick.color": INK2, "ytick.color": INK2, "xtick.labelsize": 9, "ytick.labelsize": 9,
    "lines.linewidth": 2.0, "lines.markersize": 6, "legend.frameon": False, "legend.fontsize": 9,
    "legend.labelcolor": INK2, "figure.dpi": 110, "savefig.dpi": 130, "savefig.bbox": "tight",
})


def fig(w=8.0, h=4.2):
    f, ax = plt.subplots(figsize=(w, h))
    return f, ax


def subtitle(ax, text):
    """Dòng phụ ngay dưới tiêu đề (đẩy tiêu đề lên để không đè nhau). Gọi SAU ax.set_title."""
    ax.set_title(ax.get_title(loc="left"), loc="left", pad=18)
    ax.text(0, 1.015, text, transform=ax.transAxes, color=INK2, fontsize=9, va="bottom")


def save(f, path):
    f.savefig(path)
    plt.close(f)


def fmt_int(x):
    return f"{int(round(x)):,}".replace(",", ".")


def vn(x, d=0):
    """Số kiểu Việt cho nhãn trong biểu đồ (khớp README): 1.768 ; 23,6 ; 105,9."""
    return f"{x:,.{d}f}".replace(",", "\x00").replace(".", ",").replace("\x00", ".")


def count_fmt(x, _=None):
    """Nhãn trục số đếm: 2,5M / 120k / 1,5k / 850 (không làm tròn mất phân biệt giữa các vạch)."""
    a = abs(x)
    if a >= 1e6:
        v, u = x / 1e6, "M"
    elif a >= 1e4:
        return f"{x / 1e3:.0f}k"
    elif a >= 1e3:
        v, u = x / 1e3, "k"
    else:
        return f"{x:.0f}"
    t = f"{v:.1f}".rstrip("0").rstrip(".")
    return t.replace(".", ",") + u
