# Hợp đồng Kafka topic

> Phụ trách: Cloud/DevOps + AI. Nội dung message: [schema.md](schema.md) và `schemas/*.schema.json`.
> Một topic chỉ có **một bên ghi**. Đổi tên topic, key hoặc schema phải được cả nhóm thống nhất trước.
>
> Bổ sung 2026-11-20: topic dùng chung cho mọi khách hàng; message đầu vào **không** mang `tenant_id` (gắn ở Silver, xem [multi-tenancy.md](multi-tenancy.md#3-danh-tính-khách-hàng-khi-tiếp-nhận-dữ-liệu)). Partition không phải ranh giới bảo mật.

## 1. Tổng quan

| Topic | Hướng | Bên ghi | Bên đọc (consumer group) | Key | Partitions | Schema |
| --- | --- | --- | --- | --- | --- | --- |
| `soil-readings` | Đầu vào | Replayer | Spark (`spark-bronze`) | `block_id` | 6 | `soil-reading.v1.schema.json` |
| `weather-readings` | Đầu vào | Replayer | Spark (`spark-bronze`) | `farm_id` | 3 | `weather-reading.v1.schema.json` |
| `farm-activities` | Đầu vào | Replayer | Spark (`spark-bronze`) | `block_id` | 3 | `farm-activity.v1.schema.json` |
| `block-metrics` | Đầu ra | Spark (`gold_block_metrics`) | Backend (`backend-realtime`) | `block_id` | 6 | `block-metrics.v1.schema.json` |
| `alerts` | Đầu ra | Spark (`gold_alerts`) | Backend (`backend-realtime`) | `block_id` | 3 | `alert.v1.schema.json` |

Spark Structured Streaming tự quản lý offset trong checkpoint trên S3; tên consumer group ở trên dùng để theo dõi lag và nhận diện trên Kafka UI.

## 2. Cấu hình chung

| Thuộc tính | Giá trị | Lý do |
| --- | --- | --- |
| Định dạng | JSON UTF-8, một bản ghi mỗi message | Dễ đọc, dễ debug; khối lượng nhỏ |
| Key | Chuỗi UTF-8 | Message cùng key vào cùng partition → giữ thứ tự theo ô / nông trại |
| Retention | 7 ngày (`retention.ms=604800000`) | Kafka là bộ đệm; dữ liệu lâu dài nằm ở Bronze |
| `cleanup.policy` | `delete` | Dữ liệu dạng sự kiện, không phải bảng trạng thái |
| Kích thước tối đa | 64 KB/message | Bản ghi lớn nhất (nhật ký canh tác) dưới 2 KB |
| Replication factor | 1 (Phase 1, một broker) | Phase 2: 3 |

## 3. Yêu cầu với bên ghi

| Yêu cầu | Giá trị |
| --- | --- |
| `acks` | `all` |
| `enable.idempotence` | `true` (tránh trùng do gửi lại ở tầng producer) |
| Kiểm tra trước khi gửi | Replayer **không** kiểm tra schema; dữ liệu lỗi là có chủ đích và được xử lý ở Silver. Spark ghi `block-metrics`/`alerts` phải đúng schema |
| Trường thêm khi gửi | Replayer thêm `sent_at` (giờ thật, `+07:00`) |
| Kafka header | `schema_version` (ví dụ `1.0`) |

## 4. Yêu cầu với bên đọc

- Không giả định message chỉ đến một lần: luôn loại trùng theo `event_id` (đầu vào) hoặc `alert_id` (cảnh báo).
- Không giả định thứ tự giữa các key khác nhau; chỉ có thứ tự trong cùng một key.
- Bỏ qua trường lạ thay vì báo lỗi (cho phép thêm trường không phá vỡ tương thích).

## 5. Thay đổi schema

| Loại thay đổi | Cách làm |
| --- | --- |
| Thêm trường tùy chọn | Giữ `schema_version` (1.x), cập nhật schema và dữ liệu mẫu, CI phải xanh |
| Đổi tên, xóa trường, đổi kiểu | Tăng major (`2.0`); tạo file `*.v2.schema.json`; bên đọc hỗ trợ cả hai phiên bản trong thời gian chuyển đổi |
