# Hợp đồng API (bản nháp)

> **DRAFT – chưa triển khai.** Endpoint và trường dưới đây là đề xuất để các vai trò làm việc song song; chưa có backend nào hiện thực chúng. Mọi thay đổi theo quy trình ở [team-workflow.md](team-workflow.md#6-thay-đổi-ảnh-hưởng-nhiều-vai-trò).
>
> Phụ trách: FullStack, review bởi Cloud/DevOps (API dữ liệu) và AI (API chatbot).
> Đặc tả chi tiết dạng máy đọc (cũng là bản nháp): [api/openapi.yaml](api/openapi.yaml). WebSocket: [api/websocket.md](api/websocket.md). Chatbot: [ai-query-contract.md](ai-query-contract.md).

## Quy ước chung

| Quy ước | Giá trị |
| --- | --- |
| Tiền tố | `/api/v1` |
| Định dạng | JSON UTF-8; thời gian ISO 8601 `+07:00`, là **thời gian mô phỏng** trừ khi ghi rõ |
| Xác thực | `Authorization: Bearer <token>` cho mọi endpoint trừ `/health` và `/auth/*` |
| Phạm vi dữ liệu | Luôn là khách hàng của phiên. **Không** endpoint nào nhận `tenant_id` từ client |
| Tài nguyên không thuộc khách hàng | Trả `404`, không phải `403`, để không tiết lộ sự tồn tại |
| Lỗi | `{"code": "block_not_found", "message": "..."}` |
| Phân trang | `limit` (mặc định 100, tối đa 500) và `cursor` |

## 1. Xác thực

**Chưa chốt phương án.** Hai lựa chọn:

| Phương án | Ưu | Nhược |
| --- | --- | --- |
| A. Backend tự quản lý: mật khẩu băm trong PostgreSQL, cấp JWT ngắn hạn + refresh token | Không thêm dịch vụ, đơn giản cho Phase 1 | Nhóm tự chịu trách nhiệm bảo mật mật khẩu |
| B. Nhà cung cấp danh tính (ví dụ Keycloak chạy trong Docker) | Chuẩn OIDC, sẵn tính năng | Thêm một service phải vận hành |

Đề xuất: **A** cho Phase 1, giữ token theo chuẩn JWT để có thể chuyển sang B ở Phase 2. FullStack quyết định trước mốc tích hợp đầu tiên.

| Method | Path | Mô tả | Mức |
| --- | --- | --- | --- |
| POST | `/auth/login` | Email + mật khẩu → access token, refresh token | Must |
| POST | `/auth/refresh` | Làm mới access token | Must |
| POST | `/auth/logout` | Thu hồi refresh token | Must |
| POST | `/auth/register` | Tạo user và tenant mới | Optional (F15) |
| GET | `/me` | User, vai trò, danh sách tenant và farm được phép | Must |

Payload token đề xuất (claim): `sub` (user_id), `tenant_id`, `role`, `exp`.

## 2. Quản lý trang trại và ô

| Method | Path | Mô tả | Mức |
| --- | --- | --- | --- |
| GET | `/farms` | Trang trại của khách hàng | Must |
| GET | `/farms/{farm_id}` | Chi tiết trang trại | Must |
| GET | `/farms/{farm_id}/blocks` | Danh sách ô kèm trạng thái mới nhất | Must |
| GET | `/blocks/{block_id}` | Chi tiết ô: giống, ngày gieo, loại đất, thiết bị | Must |
| POST | `/farms`, `/farms/{farm_id}/blocks` | Tạo trang trại, ô | Optional (F15) |
| PATCH | `/farms/{farm_id}`, `/blocks/{block_id}` | Sửa thông tin | Optional (F15) |
| GET | `/farms/{farm_id}/devices` | Thiết bị đã đăng ký | Optional |

Đăng ký thiết bị qua giao diện (cấp credential cho thiết bị) thuộc Phase 2.

## 3. Số đo mới nhất

| Method | Path | Nguồn | Mức |
| --- | --- | --- | --- |
| GET | `/overview?farm_id=` | PostgreSQL `plot_latest_state` | Must |
| GET | `/blocks/{block_id}/latest` | PostgreSQL `plot_latest_state` | Must |
| GET | `/clock` | Đồng hồ mô phỏng | Must |

Ví dụ `GET /blocks/DT-TMU-01-B03/latest`:

```json
{
  "block_id": "DT-TMU-01-B03",
  "as_of": "2026-01-12T14:00:00+07:00",
  "soil_moisture_pct": 41.2,
  "soil_temp_c": 28.4,
  "soil_ec_ds_m": 0.61,
  "battery_v": 3.81,
  "last_reading_at": "2026-01-12T13:45:00+07:00",
  "crop_stage": "flowering",
  "moisture_status": "waterlogged",
  "status": "attention",
  "open_alert_count": 1
}
```

## 4. Số đo lịch sử

| Method | Path | Nguồn | Mức |
| --- | --- | --- | --- |
| GET | `/blocks/{block_id}/metrics?from=&to=&resolution=1h\|1d` | `gold.block_metrics` / `gold.daily_block_summary` | Must |
| GET | `/blocks/{block_id}/activities?from=&to=` | `silver.farm_activities` | Must |
| GET | `/farms/{farm_id}/weather?from=&to=` | `gold.daily_block_summary` (cột thời tiết) | Must |

Giới hạn: khoảng tối đa 31 ngày với `1h`, 180 ngày với `1d`.

## 5. Cảnh báo

| Method | Path | Mô tả | Mức |
| --- | --- | --- | --- |
| GET | `/alerts?farm_id=&block_id=&severity=&alert_type=&status=&from=&to=` | Danh sách cảnh báo | Must |
| GET | `/alerts/{alert_id}` | Chi tiết, kèm `evidence` | Must |
| POST | `/alerts/{alert_id}/actions` | `{"action": "seen" \| "resolved", "note": "..."}` | Optional (F18) |
| GET / PUT | `/farms/{farm_id}/alert-settings` | Ngưỡng cảnh báo theo trang trại | Optional (F17) |

## 6. Cập nhật thời gian thực

WebSocket `/ws/stream` với token trong lần bắt tay. Server chỉ đẩy message của khách hàng trong token. Loại message: `block_metric`, `alert`, `clock`, `heartbeat`. Chi tiết: [api/websocket.md](api/websocket.md).

## 7. Chatbot

| Method | Path | Mô tả | Mức |
| --- | --- | --- | --- |
| POST | `/chat` | Gửi câu hỏi; trả lời và danh sách công cụ đã gọi | Must |
| GET | `/chat/sessions/{session_id}` | Lịch sử một phiên | Optional |

Request:

```json
{ "question": "Có ô nào đang bị úng không?", "session_id": null, "context": { "farm_id": "DT-TMU-01" } }
```

Response:

```json
{
  "answer": "Tính đến 14:00 ngày 12/01/2026, ô B03 đang úng ...",
  "session_id": "c-8f2...",
  "as_of": "2026-01-12T14:00:00+07:00",
  "status": "answered",
  "tool_calls": [
    { "tool": "list_alerts", "arguments": { "alert_type": "waterlogging", "status": "open" }, "row_count": 1 }
  ]
}
```

`status` ∈ `answered`, `no_data`, `out_of_scope`, `forbidden`. Giao tiếp nội bộ backend ↔ AI service: [ai-query-contract.md](ai-query-contract.md#6-giao-tiếp-backend--ai-service).

## Trạng thái

| Thành phần | Trạng thái |
| --- | --- |
| Tài liệu này | Draft |
| `api/openapi.yaml` | Draft, chưa gồm `/auth/*`, `/me`, quản lý trang trại, `/chat` (đang dùng tên cũ `/agent/ask`) – cần đồng bộ |
| Backend | Planned |
