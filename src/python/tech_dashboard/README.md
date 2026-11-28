# Dashboard kỹ thuật (CPU, RAM, ổ cứng, container)

Dashboard Streamlit theo dõi sức khỏe máy chạy data pipeline.

Nó tách biệt với dashboard thị trường ở `src/python/dashboard/`: image, container, cổng và compose riêng,
không cần ClickHouse hay service nào khác.

| | |
|---|---|
| Địa chỉ | http://localhost:8502 |
| Image | `ecom-tech-dashboard:latest` |
| Container | `streamlit_tech_dashboard` (compose project `tech-dashboard`) |
| Giới hạn | 1 CPU, 512 MB RAM |

## Chạy

Các lệnh chạy từ thư mục gốc của repo.

```bash
# build image và bật
docker compose -f src/python/tech_dashboard/docker-compose.yml up -d --build

# dừng và xoá container (giữ image)
docker compose -f src/python/tech_dashboard/docker-compose.yml down

# kiểm tra (PowerShell: bỏ phần MSYS_NO_PATHCONV=1)
MSYS_NO_PATHCONV=1 docker exec -w /app streamlit_tech_dashboard python smoke_test.py
```

Code được **copy vào image**, không mount. Sửa code xong phải chạy lại lệnh `up -d --build`.
Nhờ vậy có thể đem image sang máy khác để demo:

```bash
docker save ecom-tech-dashboard:latest -o ecom-tech-dashboard.tar
# trên máy khác
docker load -i ecom-tech-dashboard.tar
docker run -d -p 8502:8502 --name streamlit_tech_dashboard ecom-tech-dashboard:latest
```

Giao diện tải font Inter và icon từ trình duyệt; không có mạng thì dùng font hệ thống.

## Điều khiển (sidebar)

| Điều khiển | Tác dụng |
|---|---|
| Khoảng thời gian | 1 giờ (mỗi điểm 10 giây), 6 giờ (1 phút), 24 giờ (5 phút), 7 ngày (30 phút). Mỗi điểm là trung bình của khoảng đó, nên đỉnh ngắn trông thấp hơn khi xem khoảng dài |
| Tự làm mới | Bật / tắt. Chỉ phần nội dung trang được vẽ lại |
| Chu kỳ làm mới | 5, 10, 30 hoặc 60 giây |

Đổi sáng / tối: menu ⋮ > Settings. Mặc định là giao diện sáng. Trên biểu đồ, kéo chuột để phóng to, nhấp đúp để
trở lại (khi tự làm mới đang bật, mức phóng to có thể bị đặt lại; nên tắt khi cần soi kỹ).

## Các trang

### 1. Tổng quan
Trả lời: máy có đang quá tải hay sắp hết tài nguyên không?

- 6 thẻ KPI: CPU, RAM, ổ cứng (tổng các ổ, cảnh báo theo ổ đầy nhất), mạng, thời gian chạy liên tục, số cảnh báo đang mở.
- Bảng **cảnh báo đang mở**: mức, chỉ số, giá trị, ngưỡng, thời điểm bắt đầu vượt. Chỉ nhìn lại 1 giờ, lâu hơn thì ghi "hơn 1 giờ".
- Biểu đồ CPU, RAM, mức đầy từng ổ, lưu lượng mạng.

### 2. CPU & RAM
- CPU toàn máy, heatmap tải từng core, nhiệt độ CPU.
- RAM chia **đang dùng + cache + trống** (ba phần cộng lại bằng tổng RAM), swap.
- Top 6 tiến trình theo CPU và theo RAM (giá trị hiện tại).
- Bảng dữ liệu và nút tải CSV.

### 3. Ổ cứng
- Dung lượng từng ổ.
- **Dự báo**: số ngày đến khi chạm 90% (rê chuột vào ⓘ để xem số ngày đến khi đầy 100%).
  Tốc độ tăng = trung vị chênh lệch giữa các mẫu cách nhau 1 giờ trong 7 ngày gần nhất, × 24.
  Dùng trung vị để đợt file tạm hay lần dọn đĩa không làm lệch. Đây là ngoại suy tuyến tính, chỉ để ước lượng.
- `docker_data.vhdx`: file đĩa ảo của Docker Desktop, không tự co lại (xem `docs/DISK_USAGE_REPORT.md`).
- Theo từng ổ: tốc độ đọc / ghi, IOPS, độ trễ, dung lượng đã dùng.

### 4. Container
- Số container đang chạy, tổng số lần restart, container căng CPU / RAM nhất.
- CPU và RAM hiện tại **so với giới hạn** của từng container.
- Diễn biến từng container (mỗi container một ô, cùng thang 0–100%; chọn xem RAM hoặc CPU).
- Bảng trạng thái, health check, số lần restart.

Giới hạn CPU / RAM được chép tay từ `docker-compose.yml` gốc vào `CONTAINERS` trong `core/mock_data.py`.
Đổi compose thì phải sửa cả ở đây.

## Chỉ số và ngưỡng cảnh báo

Đạt ngưỡng (≥) là cảnh báo. Sửa ngưỡng ở `core/thresholds.py`. Đây là ngưỡng đặt cho demo, cần chỉnh lại theo máy thật.

| Chỉ số | Đơn vị | Cần lưu ý | Nghiêm trọng |
|---|---|---|---|
| CPU toàn máy | % | 75 | 90 |
| Nhiệt độ CPU | °C | 75 | 85 |
| RAM đang dùng (không tính cache) | % | 80 | 90 |
| Swap | % | 25 | 50 |
| Dung lượng đĩa | % sức chứa | 80 | 90 |
| Độ trễ đĩa | ms | 20 | 50 |
| CPU container | % giới hạn | 80 | 95 |
| RAM container | % giới hạn | 85 | 95 |

Chỉ hiển thị, không có ngưỡng: IOPS, tốc độ đọc / ghi (MB/s), mạng (MB/s), uptime, `docker_data.vhdx` (GB).

Cảnh báo xét **giá trị tức thời**, nên một chỉ số dao động sát ngưỡng có thể hiện rồi mất. Dashboard
không lưu lịch sử cảnh báo và không gửi thông báo.

## Quy ước màu

| Màu | Ý nghĩa |
|---|---|
| Xanh | Chỉ số đang được nhấn |
| Xanh nhạt | Cache (một phần của RAM) |
| Xám | Bối cảnh: phần còn trống, giới hạn |
| Cam | Chuỗi thứ hai (ghi đĩa, dữ liệu gửi) |
| Vàng | Cần lưu ý (kèm chữ hoặc đường ngưỡng có nhãn) |
| Đỏ | Nghiêm trọng (kèm chữ hoặc đường ngưỡng có nhãn) |

Trong lưới biểu đồ container, đường ngưỡng vàng được giải thích ở dòng phụ đề của card.
Heatmap dùng một sắc xanh: giá trị càng cao thì càng đậm (giao diện tối: càng sáng).

## Số liệu giả lập được sinh thế nào (`core/mock_data.py`)

- Mỗi giá trị là **hàm tất định** của (`SEED`, tên chỉ số, mốc thời gian), không lưu file hay database.
  Thời gian trôi thì có điểm mới, phần lịch sử giữ nguyên.
- Nhiễu trơn (nội suy giữa các nút ngẫu nhiên) cộng với chu kỳ ngày: thấp lúc 3 giờ, cao lúc 15 giờ (giờ Việt Nam).
- Mỗi khung 2 giờ có một đợt **"Spark batch"** dài 12–40 phút: CPU, RAM, swap, đọc / ghi đĩa, mạng và các container
  Spark / ClickHouse cùng tăng. Không phải đợt nào cũng đủ mạnh để vượt ngưỡng.
- Đĩa đầy dần, cứ 21 ngày "dọn" một lần để không tăng vô hạn; `vhdx` cũng nhỏ lại vào lúc đó. Máy "khởi động lại" mỗi 5 ngày.
- Ổ C: và RAM của `kafka_1` được đặt cao để phần cảnh báo có dữ liệu minh hoạ. Mức cụ thể thay đổi theo thời điểm demo.
- Trạng thái và số lần restart của container là giá trị cố định. Tiến trình và container được sinh riêng với số liệu
  toàn máy, nên **không cộng khớp** với tổng của máy.

Muốn ra bộ số khác, đổi `SEED`.

## Nối số liệu thật (chưa làm)

**Giới hạn cần biết:** trên Docker Desktop (Windows), `psutil` chạy *trong container* chỉ thấy máy ảo WSL,
**không thấy máy Windows thật** (không thấy đúng ổ C:, E:, tổng RAM hay tiến trình Windows).
Muốn đo máy thật cần:

1. Một **agent chạy trên Windows** (script Python dùng `psutil`, hoặc `windows_exporter`) lấy mẫu định kỳ.
   Nhiệt độ CPU cần công cụ khác vì `psutil` không hỗ trợ trên Windows.
2. Nơi lưu chuỗi thời gian (Prometheus, một bảng ClickHouse hoặc file).
3. Số liệu container lấy từ Docker API (`docker stats`, `docker inspect`) hoặc cAdvisor.
4. Viết lại các hàm trong `core/data_source.py`, **giữ nguyên tên hàm, tên cột và đơn vị**.
   Thông tin cấu hình (`N_CORES`, `RAM_TOTAL_GB`, `DISKS`...) cũng phải lấy từ máy thật.

Các trang gần như chỉ đọc qua `data_source.py`. `smoke_test.py` còn gọi thẳng `mock_data` để kiểm tra tính tất định,
nên cần sửa phần đó khi chuyển sang số thật.

| Hàm | Trả về |
|---|---|
| `history(range_key, now)` | Một dòng mỗi mốc: `time`, `cpu_pct`, `cpu_temp_c`, `core_<n>`, `ram_{used,cache,free}_gb`, `ram_pct`, `swap_used_gb`, `swap_pct`, `disk_<ổ>_{used_gb,pct,read_mbs,write_mbs,iops,latency_ms}`, `vhdx_gb`, `net_{rx,tx}_mbs` |
| `latest(now)`, `recent(now, seconds)`, `disk_trend(now, days)` | Cùng cột: giá trị hiện tại, mẫu 10 giây gần đây, mẫu theo giờ |
| `container_history(range_key, now)`, `recent_containers(now, seconds)` | `container`, `time`, `cpu_pct`, `mem_pct` (so với giới hạn), `mem_mb`, `mem_limit_mb`, `cpu_limit` |
| `container_status(now)` | `container`, `status`, `health`, `restarts`, `uptime_s` |
| `top_processes(now)` | `process`, `cpu_pct`, `mem_mb` |
| `uptime_seconds(now)` | Số giây |

`now` là epoch giây (UTC). Cột `time` là giờ Việt Nam, không gắn múi giờ.

## Cấu trúc thư mục

```
tech_dashboard/
  app.py                  điểm vào: điều hướng + sidebar
  views/                  1_overview, 2_cpu_ram, 3_disk, 4_containers
  core/
    data_source.py        lớp đọc số liệu (nơi thay khi nối số thật)
    mock_data.py          sinh số liệu giả
    thresholds.py         ngưỡng, cảnh báo đang mở, dự báo đầy đĩa
    theme.py              bảng màu sáng / tối, template Plotly
    charts.py             các loại biểu đồ
    components.py         CSS, KPI, card, bảng cảnh báo, tự làm mới
  .streamlit/config.toml  theme Streamlit
  smoke_test.py           kiểm tra số liệu giả + chạy 4 trang ở mọi khoảng thời gian
  requirements.txt
  dashboard.dockerfile
  docker-compose.yml
  .dockerignore
```

`theme.py`, một phần `components.py` và `config.toml` được chép rút gọn từ `src/python/dashboard/` để thư mục này
độc lập. Sửa giao diện ở bên kia không tự áp dụng sang đây.
