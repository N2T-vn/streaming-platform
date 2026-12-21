# Interfaces

> Phase 1 không có website ([ADR-0006](adr/0006-reduce-application-layer.md)). Các interface bắt buộc là **interface dữ liệu** (MQTT, Kafka, bảng lakehouse) và **interface khai thác** (query CLI, agent tools). API web cũ được giữ làm tham khảo ở cuối tài liệu.

## 1. Interface dữ liệu

| Interface | Định nghĩa | Tài liệu |
|---|---|---|
| MQTT (cloud) | `agristream/{farm_id}/{stream}`, QoS 1, X.509 | [data-contract.md](data-contract.md#mqtt-aws-iot-core) |
| Kafka topics | `soil-readings`, `weather-readings`, `farm-activities` | [data-contract.md](data-contract.md#kafka-topics), [schemas/](../schemas/) |
| Lakehouse | Delta tables Bronze, Silver (theo topic), Quarantine, Gold `block_hourly_metrics`, Gold `block_alerts` | [data-contract.md](data-contract.md#bronze-silver-và-gold) |

## 2. Query CLI

[`services/spark-jobs/query_gold.py`](../services/spark-jobs/query_gold.py) đọc Gold cho **một tenant được chỉ định rõ** (`--tenant` bắt buộc). Dùng cho kiểm chứng kết quả và bằng chứng cách ly tenant trong thí nghiệm. Không có chế độ đọc mọi tenant.

## 3. Agent tools (thiết kế, chưa triển khai)

> Trong đồ án chuyên ngành, AI agent chỉ ở mức nghiên cứu ([ADR-0007](adr/0007-ai-agent-research-only.md)). Bảng dưới là **đặc tả thiết kế** để triển khai ở giai đoạn sau, chưa có code.

Thiết kế và lý do lựa chọn: [research/04-ai-agent.md](research/04-ai-agent.md).

| Tool | Tham số | Trả về | Nguồn |
|---|---|---|---|
| `list_blocks` | — | Các block của tenant: farm, giống, ngày gieo | `data/reference/` |
| `get_block_status` | `block_id` | Giờ mới nhất trong Gold, `crop_stage`, `days_after_sowing`, cảnh báo đang mở, `as_of` | Gold |
| `get_hourly_history` | `block_id`, `from`, `to`, `metric` | Chuỗi giá trị theo giờ | Gold |
| `get_alerts` | `block_id?`, `from?`, `to?` | Danh sách cảnh báo | Gold `block_alerts` |
| `lookup_protocol` | `stage` hoặc `activity_type` | Khuyến nghị theo quy trình | `protocol.json`, `varieties.json` |

Quy tắc chung:

- `tenant_id` được cố định khi khởi tạo lớp tool; **không phải tham số của tool**.
- `block_id` ngoài tenant → `{"error": "forbidden"}`; không có dữ liệu → `{"error": "no_data"}`.
- Không có tool chạy SQL tự do; tool chỉ đọc; agent không có credential S3.
- Mọi kết quả số liệu kèm `as_of`.

## 4. Tham khảo: API web (không thuộc Phase 1)

Dashboard web đang dùng ([services/web-api](../services/web-api/README.md)) có API riêng: REST `/api/farms`, `/api/farms/{id}/live|analytics|pipeline`, `/api/region` và luồng Server-Sent Events `/api/stream`. [api/openapi.yaml](api/openapi.yaml) và [api/websocket.md](api/websocket.md) mô tả backend REST/WebSocket của thiết kế trước (dashboard, đăng nhập, PostgreSQL). Các file này được giữ để tham khảo và vẫn được kiểm tra cú pháp trong CI, nhưng **không thuộc phạm vi nghiệm thu**. Nếu P1 cần viewer read-only, chỉ triển khai tập con đọc Gold.
