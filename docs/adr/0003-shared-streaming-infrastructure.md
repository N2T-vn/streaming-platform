# ADR-0003: Dùng chung Kafka và Spark cho mọi khách hàng

- **Trạng thái:** Accepted
- **Ngày:** 2026-11-20
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Nền tảng phục vụ nhiều khách hàng (chủ trang trại), mỗi khách hàng có ít thiết bị (vài chục node, chu kỳ 15 phút). Cần quyết định tách khách hàng ở tầng hạ tầng (silo) hay dùng chung hạ tầng và tách ở tầng dữ liệu/ứng dụng (pool).

## Quyết định

- Dùng **chung** topic Kafka, Spark application và bảng Delta cho mọi khách hàng.
- `tenant_id` do nền tảng gắn ở Silver bằng sổ đăng ký thiết bị; dữ liệu thiết bị không tự khai `tenant_id`.
- Tách dữ liệu được bảo đảm ở backend (mọi truy vấn lọc theo khách hàng của phiên) và ở công cụ chatbot.

## Lý do

- Lưu lượng mỗi khách hàng rất nhỏ; hạ tầng riêng cho từng khách hàng lãng phí và không khả thi về chi phí.
- Thêm khách hàng không cần tạo topic, job hay bảng mới.
- Phù hợp quy mô nhóm 3 người.

## Hệ quả

- **Tích cực:** chi phí và vận hành không tăng theo số khách hàng; một pipeline để kiểm thử.
- **Tiêu cực:**
  - Kafka partition và S3 prefix **không** là ranh giới bảo mật; một lỗi ở backend có thể làm lộ dữ liệu khách hàng khác. Kiểm thử tách dữ liệu là bắt buộc ([multi-tenancy.md](../multi-tenancy.md#9-kịch-bản-kiểm-thử-tách-dữ-liệu)).
  - Một khách hàng gửi lưu lượng bất thường ảnh hưởng tới khách hàng khác (noisy neighbor); Phase 1 không có giới hạn lưu lượng theo khách hàng.
  - Xóa dữ liệu một khách hàng cần thao tác trên bảng dùng chung (phân vùng `tenant_id` giúp việc này).

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| Topic riêng cho từng khách hàng | Số topic tăng theo khách hàng; Spark phải đăng ký theo pattern; không đem lại cách ly thật nếu không thêm ACL |
| Bucket hoặc prefix S3 riêng + IAM riêng cho từng khách hàng | Cách ly mạnh hơn nhưng backend vẫn cần đọc mọi khách hàng; phức tạp cho Phase 1 |
| Hạ tầng riêng cho từng khách hàng | Chi phí không khả thi |

## Điều kiện xem xét lại

- Có khách hàng yêu cầu cách ly theo hợp đồng hoặc quy định.
- Có khách hàng có lưu lượng lớn ảnh hưởng tới khách hàng khác.
- Kiểm thử phát hiện rò rỉ dữ liệu không thể khắc phục triệt để ở tầng ứng dụng.
