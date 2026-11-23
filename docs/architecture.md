# Kiến trúc hệ thống

## Định hướng

Phase 1 là một **hybrid proof of concept**: các thành phần compute chạy local bằng Docker Compose, còn lớp lưu trữ phân tích mục tiêu là Amazon S3 + Delta Lake. Amazon S3 là dịch vụ AWS duy nhất phục vụ workload trong Phase 1; IAM và bucket policy chỉ dùng để cấp quyền tối thiểu cho S3.

```mermaid
flowchart LR
    G[Generator / Replayer] --> K[Kafka]
    K --> S1[S1 Spark Structured Streaming]
    S1 --> B[Bronze]
    B --> S2[S2 Spark Structured Streaming]
    S2 --> Q[Quarantine]
    S2 --> SI[Silver]
    SI --> B1[B1 Spark Batch]
    B1 --> GO[Gold hourly metrics]
    B -. local Parquet / target S3 Delta .-> L[(Lakehouse)]
    SI --> P[(PostgreSQL serving)]
    GO --> API[Backend API]
    P --> API
    API --> UI[Dashboard]
    API --> AI[Optional AI tools]
```

## Ranh giới xử lý bắt buộc

- **S1** đọc ba Kafka input topics bằng `readStream`, giữ raw JSON và Kafka metadata, ghi Bronze.
- **S2** đọc Bronze bằng `readStream`, parse/validate/normalize, gắn `tenant_id`, deduplicate, ghi Silver và Quarantine.
- **B1** đọc Silver bằng batch `read`, tổng hợp hourly Gold và overwrite kết quả dẫn xuất để rerun deterministic.
- Gold không được tạo bằng streaming. Weather phải được aggregate riêng ở farm/hour trước khi join với soil theo block để không nhân rainfall.

## Trách nhiệm thành phần

| Thành phần | Trách nhiệm | Không làm |
|---|---|---|
| Generator/Replayer | Sinh hoặc replay JSON events, thêm `sent_at`, publish Kafka | Không làm sạch dữ liệu |
| Kafka | Buffer, partition và giữ thứ tự theo key | Không phải storage lâu dài hay security boundary |
| Spark | Bronze/Silver/Gold, quality, dedup, aggregation | Không phục vụ query trực tiếp cho user |
| S3 + Delta Lake | Storage phân tích lịch sử mục tiêu | Không thay thế backend serving |
| PostgreSQL | Metadata, registry, latest state và application state | Không lưu toàn bộ time-series lịch sử |
| Backend | Authentication, authorization, REST/WebSocket và query tools | Không cho client truy cập trực tiếp S3/Kafka |
| Dashboard/AI | Hiển thị và hỏi dữ liệu qua backend | Không tự chọn `tenant_id` hoặc chạy SQL tự do |

## Multi-tenancy và authorization

Payload thiết bị chỉ chứa `farm_id`, `block_id`, `node_id` hoặc `station_id`; `tenant_id` phải được suy ra từ trusted registry. Backend lấy tenant từ token/session, không nhận tenant tùy ý từ client. Mọi query farm/block đều kiểm tra quyền; tài nguyên ngoài quyền trả `404`.

Kafka partition và S3 prefix không phải ranh giới bảo mật. Quyền truy cập được thực thi ở registry, Silver/Gold lineage và backend.

## Storage và recovery

Local development dùng Parquet tại `data/lakehouse-local/` với checkpoint riêng cho S1 và S2. S3 + Delta Lake là storage target của Phase 1; AWS integration chưa được coi là hoàn thành nếu chưa có bằng chứng đọc/ghi Delta, checkpoint và restart.

Checkpoint phải ổn định theo tên query. Không xóa checkpoint để “làm sạch” nếu chưa xác định dữ liệu cần giữ. B1 overwrite toàn bộ Gold local để tránh duplicate aggregate khi rerun; định dạng Parquet local không cung cấp transactional atomicity.

## Giới hạn

Kafka local hiện là một broker, replication factor 1. Spark local chạy trong Compose. Việc này phù hợp correctness/demo nhưng không chứng minh HA, autoscaling hay cloud-native compute.

Quyết định S3, Delta Lake, shared streaming infrastructure và PostgreSQL được lưu trong [docs/adr/](adr/README.md) để giữ traceability.
