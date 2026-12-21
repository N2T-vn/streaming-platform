# Architecture Decision Records

ADR ghi lại các quyết định kiến trúc quan trọng: bối cảnh, lựa chọn, đánh đổi và điều kiện xem xét lại. ADR **không bị sửa** sau khi chấp nhận; muốn đổi quyết định thì viết ADR mới với trạng thái `Supersedes ADR-xxxx` và cập nhật trạng thái ADR cũ thành `Superseded`.

| ADR | Tiêu đề | Trạng thái | Ngày |
| --- | --- | --- | --- |
| [0001](0001-use-amazon-s3.md) | Dùng Amazon S3 thay cho MinIO | Accepted | 2026-11-18 |
| [0002](0002-use-delta-lake.md) | Delta Lake là định dạng bảng duy nhất của lakehouse | Accepted | 2026-11-18 |
| [0003](0003-shared-streaming-infrastructure.md) | Dùng chung Kafka và Spark cho mọi khách hàng | Accepted | 2026-11-20 |
| [0004](0004-operational-postgresql.md) | PostgreSQL cho dữ liệu vận hành và serving ban đầu | Superseded by 0006 | 2026-11-20 |
| [0005](0005-cloud-streaming-iot-core-msk.md) | AWS IoT Core và Amazon MSK cho tầng truyền dẫn | Accepted | 2026-11-30 |
| [0006](0006-reduce-application-layer.md) | Giản lược lớp ứng dụng, bỏ PostgreSQL và website khỏi P0 | Accepted | 2026-11-30 |
| [0007](0007-ai-agent-research-only.md) | AI agent dừng ở mức nghiên cứu trong đồ án chuyên ngành | Accepted | 2026-12-08 |
| [0008](0008-web-dashboard-streaming.md) | Dashboard web có luồng trực tiếp từ Kafka, thay cho Streamlit | Accepted | 2026-12-12 |

## Mẫu

```markdown
# ADR-XXXX: <Tiêu đề>

- **Trạng thái:** Proposed | Accepted | Superseded by ADR-YYYY
- **Ngày:** YYYY-MM-DD
- **Người đề xuất:** <vai trò>

## Bối cảnh
## Quyết định
## Lý do
## Hệ quả
## Phương án đã cân nhắc
## Điều kiện xem xét lại
```
