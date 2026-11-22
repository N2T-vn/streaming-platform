# ADR-0001: Dùng Amazon S3 thay cho MinIO

- **Trạng thái:** Accepted
- **Ngày:** 2026-11-18
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Lakehouse cần một object storage tương thích S3. Thiết kế ban đầu dùng MinIO chạy trong Docker Compose để phát triển không tốn chi phí, rồi chuyển sang Amazon S3 khi lên cloud. Từ cuối 2025, dự án MinIO ngừng phát hành Docker image cho bản community; image còn lại không được cập nhật. Đề tài yêu cầu nền tảng chạy trên cloud.

## Quyết định

Dùng **Amazon S3** làm object storage của lakehouse ngay từ đầu Phase 1, kể cả khi compute chạy local. Không dùng MinIO.

## Lý do

- Không phải chuyển đổi lưu trữ giữa Phase 1 và Phase 2; hành vi của S3 thật (độ trễ, tính nhất quán, quyền IAM, chi phí request) được kiểm chứng sớm.
- Tránh phụ thuộc vào image không còn được bảo trì.
- Chi phí lưu trữ ở quy mô thí điểm (vài trăm nghìn bản ghi mỗi vụ) không đáng kể.

## Hệ quả

- **Tích cực:** một hệ lưu trữ duy nhất; IAM và mã hóa giống môi trường cloud thật.
- **Tiêu cực:**
  - Phát triển cần internet và tài khoản AWS; mỗi thành viên cần credential.
  - Có chi phí theo số request; micro-batch quá dày làm tăng chi phí và file nhỏ.
  - Độ trễ ghi/đọc cao hơn storage local; test tích hợp chậm hơn.
  - CI cần cấu hình OIDC để truy cập S3.
- **Biện pháp:** prefix riêng cho từng dev và CI, lifecycle xóa dữ liệu CI, AWS Budgets, trigger 30–60 giây.

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| MinIO local, S3 khi lên cloud | Image community không còn phát hành; hai môi trường lưu trữ khác nhau |
| Storage tương thích S3 khác (ví dụ SeaweedFS, RustFS) chạy local | Thêm một thành phần phải vận hành; vẫn khác S3 thật |
| LocalStack | Mô phỏng tốt cho test, nhưng không thay được S3 thật cho dữ liệu dùng chung của nhóm |

## Điều kiện xem xét lại

- Chi phí S3 vượt ngân sách Phase 1 (20 USD/tháng) dù đã giảm tần suất ghi.
- Kết nối internet làm phát triển bị gián đoạn thường xuyên → cân nhắc LocalStack cho unit/integration test, giữ S3 cho dữ liệu chung.
