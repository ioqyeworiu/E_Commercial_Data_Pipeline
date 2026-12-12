Nên dùng HAProxy để phân phối kết nối từ Dashboard tới Database (đặc biệt là ClickHouse trên Docker Swarm như hệ thống của bạn).
Dưới đây là lý do tại sao HAProxy vượt trội hơn Nginx trong bài toán đứng trước Database:

1. Bảng so sánh nhanh


Tiêu chí	HAProxy (Khuyên dùng)	Nginx (Bản miễn phí)
Kiểm tra sống/chết (Health Check)	Chủ động (Active): Tự động gọi GET /ping mỗi vài giây để biết DB còn sống hay đã treo trước khi đẩy query vào.	Bị động (Passive): Chỉ biết DB chết sau khi đã đẩy query của người dùng vào và bị lỗi (bản có phí Nginx Plus mới có Active Check).
Thuật toán chia tải DB	Hỗ trợ sẵn leastconn (ít kết nối nhất) và tối ưu cực tốt cho các kết nối TCP/HTTP kéo dài.	Mạnh về chia tải web/file tĩnh; muốn dùng các thuật toán nâng cao hoặc health check sâu cho DB phải cấu hình phức tạp.
Cập nhật IP động (Docker Swarm)	Có khối resolvers + init-addr none tích hợp sẵn, tự động cập nhật IP khi container DB đổi IP hoặc chưa kịp khởi động.	Trong bản miễn phí, Nginx thường cache cứng IP lúc khởi động. Nếu DB restart đổi IP, Nginx rất dễ báo lỗi 502 Bad Gateway trừ khi dùng mẹo cấu hình biến.
Chuyên môn hóa	Sinh ra để làm Load Balancer thuần túy (tầng 4 TCP và tầng 7 HTTP).	Sinh ra làm Web Server / Reverse Proxy, tính năng Load Balancer chỉ là một phần mở rộng.


2. Khi nào mới nên dùng Nginx?

Bạn chỉ nên dùng Nginx ở tầng ngoài cùng (đứng trước các container Dashboard Streamlit của bạn) vì ở vị trí đó Nginx làm rất tốt việc:
• Xử lý HTTPS / SSL và kết nối từ Cloudflare.
• Giữ phiên đăng nhập (ip_hash / sticky session) và chuyển tiếp WebSocket cho giao diện Dashboard.

Kết luận kiến trúc tối ưu cho hệ thống của bạn

1. Người dùng → Nginx → Các container Dashboard: Dùng Nginx để chịu tải web, WebSocket và sticky session.
2. Các container Dashboard → HAProxy → ClickHouse: Dùng HAProxy để chia tải truy vấn dữ liệu (leastconn), chủ động kiểm tra sức khỏe DB (/ping) và tự động bắt IP động trong Docker Swarm.
Bạn có cần mình hướng dẫn cách ghép cả Nginx (cho Dashboard) và HAProxy (cho ClickHouse) vào chung một hệ thống Docker Swarm sao cho tối ưu tài nguyên không?
