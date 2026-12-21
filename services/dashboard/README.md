# Dashboard thử nghiệm

> **Frontend hiện tại của dashboard web**, do [services/web-api](../web-api/README.md) phục vụ (luồng trực tiếp qua SSE + phân tích từ lakehouse). Ghi chú bên dưới mô tả bản demo cũ với `services/backend` và `public/demo/`; bản demo đó không còn khớp với frontend này.

> **Demo cũ, không thuộc phạm vi nghiệm thu Phase 1** ([ADR-0006](../../docs/adr/0006-reduce-application-layer.md)). Đọc dữ liệu demo tĩnh, không đọc Gold. Giữ lại để tham khảo cho viewer read-only (P1).

Frontend dùng HTML, CSS và JavaScript thuần. Từ thư mục gốc của repo, chạy:

```powershell
python services/backend/app.py
```

Mở [dashboard trên máy](http://127.0.0.1:8000/). Web gọi API cùng địa chỉ để đọc số đo và lưu thao tác đánh dấu đã xem cảnh báo. Xem [hướng dẫn backend](../backend/README.md) để biết cấu hình và cách chạy Docker.

Ba file trong `public/demo/` khởi tạo database khi chạy lần đầu:

- `overview.json` chứa trang trại, mốc chốt dữ liệu và trạng thái mới nhất của từng ô.
- `history.json` chứa 168 mốc giờ dùng chung. Hai mảng số đo của từng ô khớp thứ tự với `hours`. Giá trị `null` đánh dấu giờ thiếu dữ liệu.
- `alerts.json` chứa các cảnh báo đang mở tại mốc chốt dữ liệu, liên kết với ô bằng `block_id`.

Bộ dữ liệu mô phỏng lấy ID trang trại và ô từ `data/reference/`. Chọn ô để xem lịch sử độ ẩm hoặc nhiệt độ và lý do cảnh báo. Dừng máy chủ bằng Ctrl+C.
