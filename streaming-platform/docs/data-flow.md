# Luồng dữ liệu

> Phụ trách: Cloud/DevOps (luồng 2–5), FullStack (luồng 6–7), AI (luồng 1, 8). Kiến trúc: [architecture.md](architecture.md). Schema: [schema.md](schema.md).
> Các luồng dưới đây là **thiết kế**; trạng thái triển khai xem [README gốc](../README.md#trạng-thái-triển-khai).

## Sơ đồ tổng quát

```mermaid
flowchart TD
    G["1. Generator"] -->|JSONL + scenarios.json| R["2. Replayer"]
    R -->|soil-readings<br/>weather-readings<br/>farm-activities| K[["Kafka"]]
    K -->|3. Bronze queries| B[("Bronze")]
    B -->|4. Silver queries| S[("Silver")]
    REG[("PostgreSQL<br/>sổ đăng ký thiết bị")] -.->|tenant_id| S
    S -->|4. Gold queries| GD[("Gold")]
    GD -->|5. foreachBatch upsert| PGS[("PostgreSQL<br/>trạng thái mới nhất, cảnh báo")]
    GD -->|block-metrics, alerts| K2[["Kafka đầu ra"]]
    K2 -->|6. consume| BE["Backend"]
    PGS --> BE
    BE -->|6. WebSocket| UI["Dashboard"]
    GD -->|7. DuckDB delta_scan| BE
    UI -->|8. câu hỏi| BE
    BE <-->|8. công cụ có tham số| AI["AI service"]
```

## 1. Sinh dữ liệu mô phỏng

| | |
| --- | --- |
| Đầu vào | `data/reference/` (trang trại, ô, giống, quy trình), tham số (seed, số ngày, tỉ lệ lỗi) |
| Đầu ra | `data/generated/<run>/{soil-readings, weather-readings, farm-activities}.jsonl`, `scenarios.json` |
| Quy tắc | Đúng schema trong `schemas/`; file sắp theo thời gian sự kiện, trừ bản ghi "đến trễ" được đặt lệch chỗ có chủ đích; không chứa `tenant_id` |

## 2. Replayer → Kafka

- Trộn 3 file theo thời gian sự kiện, gửi vào 3 topic với key theo [topics.md](topics.md).
- Giữ khoảng cách thời gian gốc chia cho hệ số tốc độ (`SPEED`): ở x1000, 15 phút thời gian sự kiện tương ứng 0,9 giây giờ thật.
- Thêm `sent_at` (giờ thật) vào mỗi bản ghi; không sửa trường nào khác.

## 3. Kafka → Spark → Bronze

- Một streaming query cho mỗi topic, ghi nguyên trạng: `raw_value`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp`, `ingest_date`.
- Không parse, không lọc. Bronze là bản gốc lâu dài duy nhất (Kafka chỉ giữ 7 ngày).

## 4. Bronze → Silver → Gold

**Silver** (đọc Bronze dưới dạng Delta streaming source):

1. Parse JSON theo schema; bản ghi không parse được → `silver.quarantine`.
2. Tra `node_id` / `station_id` / `block_id` trong sổ đăng ký (PostgreSQL) để gắn `tenant_id`, `farm_id`. Không tìm thấy hoặc `farm_id` trong payload không khớp sổ đăng ký → `silver.quarantine`.
3. Loại trùng theo `event_id` với watermark 2 giờ trên thời gian sự kiện.
4. Kiểm tra khoảng hợp lệ ([schema.md](schema.md#7-ngưỡng-nghiệp-vụ)) → `is_valid`, `invalid_reason`.

**Gold**:

1. `block_metrics`: cửa sổ 1 giờ theo ô.
2. `daily_block_summary`: một dòng mỗi ô mỗi ngày.
3. `alerts`: áp quy tắc cảnh báo; `alert_id` tất định (cùng điều kiện → cùng id) để ghi lại không sinh trùng.

Sổ đăng ký được đọc lại ở mỗi micro-batch (bảng nhỏ) để thiết bị mới đăng ký có hiệu lực mà không cần khởi động lại Spark.

## 5. Spark → trạng thái phục vụ

Trong `foreachBatch` của các query Gold, Spark ghi vào PostgreSQL bằng **upsert** (idempotent: chạy lại cùng micro-batch không sinh dữ liệu sai).

| Bảng PostgreSQL | Nội dung | Khóa | `writer` |
| --- | --- | --- | --- |
| `plot_latest_state` | Số đo và trạng thái mới nhất của ô | `tenant_id`, `block_id` | Spark |
| `alerts` | Cảnh báo (nội dung) | `alert_id` | Spark |
| `alert_actions` | Đã xem / đã xử lý, ghi chú | `alert_id`, `action_at` | Backend |
| `tenants`, `users`, `memberships`, `farms`, `plots`, `devices`, `alert_settings` | Dữ liệu vận hành | — | Backend (Phase 1: nạp sẵn bằng seed script) |

Spark cũng ghi cùng nội dung `block_metrics` và `alerts` vào hai topic Kafka đầu ra cho nhánh thời gian thực.

## 6. Cập nhật dashboard thời gian thực

1. Backend consume `block-metrics` và `alerts` (consumer group `backend-realtime`).
2. Với mỗi message, backend xác định `tenant_id` của ô (từ PostgreSQL), rồi chỉ đẩy qua WebSocket tới các phiên của người dùng thuộc khách hàng đó.
3. Khi mới kết nối, client lấy trạng thái hiện tại qua REST (đọc `plot_latest_state`), sau đó chỉ nhận cập nhật.

## 7. Truy vấn lịch sử

Backend đọc `gold.*` và `silver.farm_activities` bằng DuckDB (`delta_scan` trên S3), **luôn** kèm điều kiện `tenant_id = <khách hàng của phiên>` do backend thêm. Kết quả giới hạn theo khoảng thời gian và số dòng.

## 8. Truy vấn của trợ lý AI

1. Người dùng gửi câu hỏi tới backend; backend gắn danh tính đã xác thực (`tenant_id`, `user_id`, danh sách trang trại được phép).
2. AI service chọn công cụ và tham số (ví dụ `list_alerts(severity="critical", from=..., to=...)`).
3. Backend kiểm tra tham số thuộc phạm vi khách hàng, thực thi truy vấn định sẵn (luồng 7 hoặc PostgreSQL), trả kết quả.
4. AI service soạn câu trả lời từ kết quả công cụ.

Chi tiết: [ai-query-contract.md](ai-query-contract.md).

## 9. Các khái niệm thời gian

| Khái niệm | Định nghĩa | Trường / nguồn |
| --- | --- | --- |
| Event time | Thời điểm sự kiện xảy ra trong dữ liệu mô phỏng | `measured_at`, `observed_at`, `performed_at` |
| Replay time | Giờ thật lúc replayer gửi bản ghi | `sent_at` |
| Ingestion time | Giờ thật lúc Kafka nhận / Bronze ghi | `kafka_timestamp`, `ingest_date` |
| Processing time | Giờ thật lúc Spark xử lý xong micro-batch | Log, metric của Spark |
| Đồng hồ mô phỏng | Event time lớn nhất đã có trong Gold | `GET /api/v1/clock` |

Quan hệ khi replay: `event time ≈ mốc bắt đầu replay (event time) + (giờ thật − giờ bắt đầu) × SPEED`. Vì vậy:

- **Độ trễ xử lý** (processing latency) đo bằng **giờ thật**: từ `sent_at` đến khi kết quả có ở Gold / topic đầu ra.
- **Độ trễ theo event time** (event-time lateness) là mức một bản ghi đến muộn so với các bản ghi cùng thời điểm; đây là đặc tính của dữ liệu, xử lý bằng watermark.
- **Độ tươi dữ liệu** (data freshness) là khoảng cách giữa vị trí hiện tại của replayer và đồng hồ mô phỏng. Ở x1000, độ trễ xử lý 60 giây tương ứng ~16,7 giờ event time; báo cáo phải ghi rõ đang đo theo thang nào.
