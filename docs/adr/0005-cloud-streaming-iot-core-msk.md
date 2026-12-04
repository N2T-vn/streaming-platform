# ADR-0005: AWS IoT Core và Amazon MSK cho tầng truyền dẫn

- **Trạng thái:** Accepted
- **Ngày:** 2026-11-30
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Đề tài yêu cầu giải pháp *truyền dẫn*, lưu trữ và phân tích dữ liệu trên nền tảng điện toán đám mây. Bản phạm vi trước (23/11) chỉ dùng Amazon S3, các thành phần còn lại chạy local; như vậy chỉ phần lưu trữ ở trên cloud. Thiết bị IoT thực tế giao tiếp qua MQTT chứ không dùng Kafka client, và cần xác thực từng thiết bị.

## Quyết định

- Thiết bị (gateway theo farm, mô phỏng) publish **MQTT/TLS** tới **AWS IoT Core**, xác thực bằng chứng chỉ X.509; IoT Policy giới hạn topic theo farm.
- IoT Rule chuyển message vào **Amazon MSK Provisioned** bằng Kafka action qua VPC destination, xác thực **SASL/SCRAM**; error action ghi message lỗi vào S3.
- Spark trên EC2 đọc MSK bằng **IAM authentication**.
- Kafka Docker local được giữ cho phát triển, CI và baseline thí nghiệm.

## Lý do

- IoT Core cung cấp định danh thiết bị và phân quyền theo topic — một tầng cách ly tenant ngay từ đầu vào.
- MSK giữ nguyên Kafka API mà S1 đang dùng; đổi broker chỉ thay cấu hình kết nối và xác thực.
- Kafka action của IoT Core hỗ trợ MSK Provisioned nhưng **không hỗ trợ MSK Serverless** (Serverless chỉ hỗ trợ IAM auth, action này không hỗ trợ IAM).

## Hệ quả

- **Tích cực:** cả ba trụ cột của đề tài chạy trên cloud; tầng truyền dẫn dùng dịch vụ managed; có thể đo độ trễ ingestion và thử nghiệm lỗi broker.
- **Tiêu cực:**
  - MSK tính phí theo giờ broker kể cả khi không có traffic → chỉ tạo khi chạy thí nghiệm.
  - Cần thêm KMS customer-managed key (secret SCRAM của MSK không dùng được key mặc định) và Secrets Manager.
  - Cấu hình mạng (security group, ENI của VPC destination) là điểm dễ lỗi nhất.
  - MQTT QoS 1 là at-least-once → bản trùng là hành vi dự kiến, S2 phải loại.

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| Chỉ S3, compute local | Không đáp ứng yêu cầu truyền dẫn/phân tích trên cloud |
| Kafka tự quản trên EC2 | Phải tự vận hành broker, TLS listener; không thể hiện dịch vụ managed. Có thể dùng làm baseline thí nghiệm |
| Amazon Kinesis Data Streams | Phải viết lại S1 và toàn bộ contract Kafka |
| MSK Serverless | IoT Core Kafka action không hỗ trợ |
| Thiết bị ghi thẳng Kafka | Không có định danh thiết bị; không giống thiết bị IoT thực tế |

## Điều kiện xem xét lại

- Chi phí MSK vượt ngân sách được phê duyệt.
- Không thông được IoT Rule → MSK sau thời gian pilot đã định (báo giảng viên trước khi đổi phạm vi).
