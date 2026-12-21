# WebSocket – luồng thời gian thực

> **Ghi chú 2026-12-12:** bản đã triển khai ([services/web-api](../../services/web-api/README.md), [ADR-0008](../adr/0008-web-dashboard-streaming.md)) dùng **Server-Sent Events** (`GET /api/stream`) và consume trực tiếp 3 topic đầu vào, chưa dùng `block-metrics`/`alerts` và chưa có token. Thiết kế dưới đây giữ làm mục tiêu khi dashboard phục vụ chủ trang trại.

> **DRAFT – chưa triển khai.** Phụ trách: FullStack, review bởi Cloud/DevOps. Tổng quan API: [../interfaces.md](../interfaces.md).
>
> Bổ sung 2026-11-20: kết nối phải mang token (query `?token=` hoặc header trong lần bắt tay); server chỉ đẩy message thuộc khách hàng trong token, tham số `farm_id` chỉ lọc thêm trong phạm vi đó.

## Kết nối

```
ws://localhost:8000/ws/stream?farm_id=DT-TMU-01
```

| Tham số | Bắt buộc | Mô tả |
| --- | --- | --- |
| `farm_id` | Không | Chỉ nhận dữ liệu của một nông trại; bỏ trống = tất cả |
| `types` | Không | Danh sách loại message, cách nhau bởi dấu phẩy, ví dụ `alert,block_metric`; mặc định tất cả |

Backend consume hai topic `block-metrics` và `alerts` (consumer group `backend-realtime`), lọc theo tham số rồi đẩy xuống client. Client chỉ nhận, không gửi dữ liệu nghiệp vụ.

## Định dạng message

Mọi message là JSON với cấu trúc chung:

```json
{ "type": "<loại>", "sent_at": "2026-11-18T20:15:03+07:00", "data": { } }
```

`sent_at` là giờ thật lúc backend gửi; thời gian nghiệp vụ nằm trong `data` và là thời gian mô phỏng.

| `type` | `data` | Tần suất |
| --- | --- | --- |
| `block_metric` | Đúng cấu trúc `schemas/block-metrics.v1.schema.json` | Mỗi khi Spark đóng một cửa sổ 1 giờ của một ô |
| `alert` | Đúng cấu trúc `schemas/alert.v1.schema.json` | Khi có cảnh báo mới |
| `clock` | `{ "sim_time": "<ISO 8601>" }` | Khi đồng hồ mô phỏng tiến lên |
| `heartbeat` | `{}` | 15 giây/lần, để client phát hiện mất kết nối |

Ví dụ:

```json
{
  "type": "alert",
  "sent_at": "2026-11-18T20:15:03+07:00",
  "data": {
    "schema_version": "1.0",
    "alert_id": "ALT-DT-TMU-01-B03-waterlogging-20260112T1400",
    "block_id": "DT-TMU-01-B03",
    "farm_id": "DT-TMU-01",
    "alert_type": "waterlogging",
    "severity": "warning",
    "detected_at": "2026-01-12T14:00:00+07:00",
    "message": "Ô B03 có độ ẩm đất vượt độ ẩm đồng ruộng liên tục 26 giờ",
    "evidence": { "soil_moisture_avg": 41.2, "field_capacity_pct": 38, "hours": 26 }
  }
}
```

## Quy tắc

- Client có thể nhận trùng message (consumer đọc lại sau khi khởi động lại): loại trùng theo `alert_id`, hoặc theo cặp `block_id` + `window_start` với `block_metric`.
- Khi mới kết nối hoặc kết nối lại, client gọi REST (`/api/v1/overview`, `/api/v1/alerts`) để lấy trạng thái hiện tại, sau đó chỉ cập nhật bằng WebSocket.
- Không nhận `heartbeat` trong 45 giây → client tự kết nối lại.
