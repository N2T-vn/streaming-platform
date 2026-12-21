# ADR-0008: Dashboard web có luồng trực tiếp từ Kafka, thay cho Streamlit

- **Trạng thái:** Accepted — bổ sung [ADR-0006](0006-reduce-application-layer.md), theo điều kiện xem xét lại "cần viewer read-only cho demo"
- **Ngày:** 2026-12-12
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Dashboard Streamlit (`services/stream-dashboard`) đọc Delta trên S3 và làm mới mỗi 5 giây. Pipeline là streaming, nhưng lớp hiển thị là polling: số đo chỉ hiện sau khi S1 và S2 đã ghi xuống S3, và màn hình không cho thấy dữ liệu đang chảy vào. Nhóm cần một dashboard thể hiện rõ tính streaming khi demo.

## Quyết định

- Thay Streamlit bằng **backend FastAPI** (`services/web-api`) và **frontend HTML/JS thuần** (`services/dashboard/public`).
- Backend là **consumer thứ hai** của 3 topic đầu vào (sau S1), với consumer group riêng, đọc từ offset mới nhất, không commit offset. Mỗi bản tin mới được đẩy xuống trình duyệt bằng **Server-Sent Events**.
- Phần phân tích (Gold, cảnh báo, độ trễ từng chặng, chất lượng dữ liệu) vẫn đọc lakehouse và chỉ đọc lại khi có phiên bản Delta mới.
- Backend chỉ đọc. Lakehouse vẫn là nguồn đúng; mỗi bảng Delta vẫn chỉ có một writer.
- Chạy trên EC2 cùng VPC với MSK, theo phiên thí nghiệm, truy cập qua Session Manager port forwarding.

## Lý do

- Consumer riêng cho phép hiển thị số đo khoảng 1 giây sau khi IoT Core nhận, không phải chờ hai trigger của S1/S2.
- SSE đủ cho luồng một chiều server → trình duyệt, trình duyệt tự kết nối lại, không cần thư viện phía client.
- Frontend không cần bước build; dùng lại khung giao diện demo cũ.

## Hệ quả

- **Tích cực:** thấy rõ dữ liệu đang chảy; tách rõ "dữ liệu trực tiếp" và "kết quả phân tích"; có độ trễ gửi → dashboard đo ngay trên trình duyệt.
- **Tiêu cực:**
  - Dữ liệu trực tiếp là dữ liệu thô, chưa qua S2 (chỉ loại trùng và gắn cờ ngoài khoảng); số trực tiếp có thể lệch Silver trong vài chục giây.
  - Thêm một service phải đóng gói và vận hành; bộ đệm trong RAM, một instance.
  - Chưa có xác thực: không được mở ra Internet; bộ chọn trang trại không phải phân quyền tenant.
  - Mất các phần chỉ Streamlit có cho đến khi viết lại (đã chuyển: độ trễ từng chặng, Quarantine, gateway, phiên bản Delta).

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| Giữ Streamlit, thêm luồng consumer trong cùng tiến trình | Trình duyệt vẫn vẽ lại theo nhịp; khó mở rộng thành giao diện cho người dùng sau này |
| Spark publish topic đầu ra (`block-metrics`, `alerts`), backend đọc topic đó | Dữ liệu sạch hơn nhưng thêm việc ở S2/B1 và độ trễ 10–25 giây; để giai đoạn sau, khi dashboard phục vụ chủ trang trại |
| WebSocket | Không cần kênh hai chiều; SSE đơn giản hơn |

## Điều kiện xem xét lại

- Dashboard phục vụ chủ trang trại: cần xác thực, phân quyền tenant và đọc topic đầu ra đã kiểm định.
- Cần nhiều instance backend: chia sẻ trạng thái qua Redis hoặc consumer group theo instance.
