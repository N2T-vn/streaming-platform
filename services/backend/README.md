# Backend dashboard

> **Không còn dùng:** frontend trong `services/dashboard/public` đã chuyển sang [services/web-api](../web-api/README.md) (FastAPI). Server SQLite này giữ lại để tham khảo.

> **Demo cũ, không thuộc phạm vi nghiệm thu Phase 1** ([ADR-0006](../../docs/adr/0006-reduce-application-layer.md)). Đọc dữ liệu demo tĩnh, không đọc Gold. Giữ lại để tham khảo cho viewer read-only (P1).

Python 3.12+ và SQLite đi kèm Python. Từ thư mục gốc của repo:

```powershell
python services/backend/app.py
```

Mở [dashboard](http://127.0.0.1:8000/) hoặc kiểm tra [trạng thái API](http://127.0.0.1:8000/api/health). Một tiến trình phục vụ frontend và API. Lần đầu chạy, SQLite được tạo tại `services/backend/instance/dashboard.sqlite3` và nạp dữ liệu mô phỏng từ `services/dashboard/public/demo/`. Các lần chạy sau dùng lại database, kể cả trạng thái đã xem cảnh báo. Để chạy một bộ dữ liệu mới, trỏ `DASHBOARD_DB_PATH` đến file SQLite mới.

| API | Kết quả |
| --- | --- |
| `GET /api/health` | Kiểm tra khả năng đọc database |
| `GET /api/overview` | Trang trại demo, mốc dữ liệu, danh sách ô và số đo mới nhất |
| `GET /api/plots/{block_id}` | Lịch sử theo giờ và cảnh báo của một ô |
| `POST /api/alerts/{alert_id}/seen` | Đánh dấu đã xem, giữ thời điểm của lần đầu. Gửi header `Content-Type: application/json` |

`schema.sql` định nghĩa các bảng trang trại, ô trồng, số đo và cảnh báo. Để đổi cấu hình, đặt các biến môi trường `DASHBOARD_HOST`, `DASHBOARD_PORT`, `DASHBOARD_DB_PATH` trước khi chạy. Giá trị mẫu nằm trong `.env.example`.

## Docker

Chạy từ thư mục gốc để image lấy được cả backend và frontend:

```powershell
docker build -f services/backend/Dockerfile -t farm-dashboard .
docker run --rm -p 127.0.0.1:8000:8000 -v farm-dashboard-data:/data farm-dashboard
```

Đây là nền tảng phát triển cục bộ cho một trang trại demo. Bản triển khai cho nhiều chủ trang trại cần xác thực, phân quyền theo tenant và tích hợp nguồn dữ liệu vận hành theo hợp đồng của dự án.
