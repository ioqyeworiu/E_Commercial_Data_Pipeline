"""
Định dạng hiển thị y như 2 crawler Selenium đang chạy (nguồn sự thật = code crawler, không phải API):

  refresh_crawler.py (dòng 228–362)
    title / brand / seller / description : get_text(strip=True), thiếu phần tử -> None
    price      : giá gốc '173.700₫' bỏ '.' ',' -> '173700₫' ; chỉ có khi đang giảm giá, không thì None
    discount   : '-22%' ; không giảm -> None
    sellPrice  : '173700' (chuỗi) ; thiếu phần tử -> 0.0 (float) ; hiếm khi 'undefined'
    sold       : token cuối của 'Đã bán 56' / 'Đã bán 1k' -> '56' / '1k' (chuỗi) ; không hiển thị -> 0 (int)
    productRate: float 1 chữ số thập phân (text[0:3]) ; productRateCount: int ; chưa có đánh giá -> None, None
    categoryTree: 'A > B > C' (bỏ 'Trang chủ' và tên sản phẩm) ; brandOrigin/madeIn/warranty: '' mặc định
    sellerRate : '4.7' ; sellerRateCount: '(5432 đánh giá)' / '(2.7k+ đánh giá)' / '(5.6tr+ đánh giá)' ;
                 widget thiếu -> 'Chưa có đánh giá' cho cả hai
    additionalInfo: ['key_<span>: value_<span kế>', ...] ; rỗng -> None
    observed_at: datetime.isoformat() có micro giây và '+07:00'
  comment_crawler.py (dòng 236–327)
    star_score int (đếm ảnh sao vàng) ; status nhãn ; images_urls ['background-image: url("...");', ...]
    created-date spans = [thuộc tính..., rate_time, use_time] -> nếu review không có 'Đã dùng ...' thì
    rate_time = thuộc tính cuối, use_time = 'Đánh giá vào ...' (lệch cột đúng như crawler thật)

CSV: ô rỗng = None. load_kafka.py dựng lại đúng kiểu JSON bằng csv_to_product / csv_to_review.
"""
import json
from datetime import datetime, timedelta, timezone

VN = timezone(timedelta(hours=7))
NO_RATING = "Chưa có đánh giá"
PRODUCT_FIELDS = [
    "urlId", "title", "brand", "price", "discount", "sellPrice", "sold", "productRate",
    "productRateCount", "categoryTree", "brandOrigin", "madeIn", "warranty", "description",
    "seller", "sellerRate", "sellerRateCount", "additionalInfo", "observed_at",
]
REVIEW_FIELDS = [
    "url_id", "user_name", "joined_duration", "Đã viết", "Đã nhận", "star_score", "status",
    "comment", "images_urls", "rate_time", "use_time", "prod_properties", "observed_at",
]
EXTRA_FIELDS = ["_kafka_key", "_dup"]


def vnd(x):
    return f"{int(x)}₫"


def sell_price(x):
    return str(int(x))


def discount(pct):
    return f"-{int(pct)}%"


def sold(n):
    """0 -> 0 (int: crawler không thấy phần tử 'đã bán') ; 56 -> '56' ; 1000..1999 -> '1k' ; 12345 -> '12k'.
    Seed: số nguyên lớn nhất thấy được là 999, mọi giá trị >= 1000 đều dạng số nguyên nghìn ('1k', '2k', '100k')."""
    n = int(n)
    if n <= 0:
        return 0
    return str(n) if n < 1000 else f"{n // 1000}k"


def seller_rate(r):
    return f"{r:.1f}"


def seller_rate_count(n):
    """(N đánh giá) ; >= 1.000: (X.Yk+ đánh giá) ; >= 100.000: (Nk+ đánh giá) ; >= 1.000.000: (X.Ytr+ đánh giá)"""
    n = int(n)
    if n < 1000:
        return f"({n} đánh giá)"
    if n < 1_000_000:
        tenth = n // 100
        whole, dec = divmod(tenth, 10)
        return f"({whole}k+ đánh giá)" if dec == 0 or whole >= 100 else f"({whole}.{dec}k+ đánh giá)"
    t = n // 100_000
    whole, dec = divmod(t, 10)
    return f"({whole}tr+ đánh giá)" if dec == 0 else f"({whole}.{dec}tr+ đánh giá)"


def product_rate(mean):
    return float(f"{mean:.1f}")


def iso(ts_us):
    """epoch micro giây -> '2026-10-07T23:54:06.972076+07:00' (luôn có phần micro giây như crawler)."""
    dt = datetime.fromtimestamp(ts_us // 1_000_000, VN).replace(microsecond=ts_us % 1_000_000)
    s = dt.isoformat()
    return s if "." in s else s.replace("+07:00", ".000000+07:00")


def relative_vi(seconds):
    """Giống snapshot_crawler.relative_vi (cách Tiki hiển thị thời gian tương đối)."""
    s = max(0, int(seconds))
    if s < 3600:
        return f"{max(1, s // 60)} phút trước"
    if s < 86400:
        return f"{s // 3600} giờ trước"
    d = s // 86400
    if d < 30:
        return f"{d} ngày trước"
    if d < 365:
        return f"{d // 30} tháng trước"
    return f"{d // 365} năm trước"


def joined(days):
    if days < 30:
        return f"Đã tham gia {max(1, int(days))} ngày"
    if days < 365:
        return f"Đã tham gia {int(days // 30)} tháng"
    return f"Đã tham gia {int(days // 365)} năm"


def use_time(hours):
    if hours < 1:
        return f"Đã dùng {max(1, int(hours * 60))} phút"
    if hours < 24:
        return f"Đã dùng {int(hours)} giờ"
    d = hours / 24
    if d < 30:
        return f"Đã dùng {int(d)} ngày"
    if d < 365:
        return f"Đã dùng {int(d // 30)} tháng"
    return f"Đã dùng {int(d // 365)} năm"


def cell(v):
    """snapshot_crawler.csv_cell: None -> '' ; list/dict -> JSON ; còn lại giữ nguyên"""
    if v is None:
        return ""
    if isinstance(v, (list, dict)):
        return json.dumps(v, ensure_ascii=False)
    return v


# ----------------------------------------------------------------------------- CSV -> message Kafka
_NULLABLE = {"title", "brand", "price", "discount", "categoryTree", "description", "seller"}


def csv_to_product(row: dict) -> dict:
    """Dựng lại record đúng kiểu JSON mà refresh_crawler gửi (thứ tự key = PRODUCT_FIELDS)."""
    out = {}
    for k in PRODUCT_FIELDS:
        v = row[k]
        if k == "urlId":
            out[k] = int(v)
        elif k == "sellPrice":
            out[k] = 0.0 if v in ("", "0.0") else v
        elif k == "sold":
            out[k] = 0 if v in ("", "0") else v
        elif k == "productRate":
            out[k] = float(v) if v != "" else None
        elif k == "productRateCount":
            out[k] = int(v) if v != "" else None
        elif k == "additionalInfo":
            out[k] = json.loads(v) if v else None
        elif k in ("sellerRate", "sellerRateCount"):
            out[k] = v if v != "" else None
        elif k in _NULLABLE:
            out[k] = v if v != "" else None
        else:
            out[k] = v
    return out


def csv_to_review(row: dict) -> dict:
    out = {}
    for k in REVIEW_FIELDS:
        v = row[k]
        if k == "url_id":
            out[k] = int(v)
        elif k == "star_score":
            out[k] = int(v) if v != "" else ""
        elif k in ("images_urls", "prod_properties"):
            out[k] = json.loads(v) if v else []
        else:
            out[k] = v
    return out
