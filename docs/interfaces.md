# Interfaces

> Các API dưới đây là contract ứng dụng Phase 1. Phần nào chưa có code phải được xem là Draft/Planned.

## Quy ước chung

- Prefix `/api/v1`.
- JSON UTF-8; timestamp ISO-8601.
- Endpoint yêu cầu `Authorization: Bearer <token>`, trừ health/auth.
- Backend lấy tenant từ token/session; client không được chọn tenant tùy ý.
- Tài nguyên ngoài quyền trả `404`.
- Pagination dùng `limit` (mặc định 100, tối đa 500) và `cursor`.

## Minimal backend API

| Method | Path | Mục đích | Trạng thái |
|---|---|---|---|
| `POST` | `/auth/login` | Đăng nhập và cấp token | Draft |
| `GET` | `/me` | User, tenant và farm được phép | Draft |
| `GET` | `/farms` | Danh sách farm của tenant | Draft |
| `GET` | `/farms/{farm_id}/blocks` | Blocks kèm latest state | Draft |
| `GET` | `/blocks/{block_id}/latest` | Latest reading/state | Draft |
| `GET` | `/blocks/{block_id}/metrics` | Hourly/daily history từ Gold | Draft |
| `GET` | `/blocks/{block_id}/activities` | Farm activity history | Draft |
| `GET` | `/alerts` | Alert list theo farm/block/severity | Draft |
| `POST` | `/chat` | Optional tenant-scoped AI query | Planned |

Machine-readable API contract được giữ tại [api/openapi.yaml](api/openapi.yaml). WebSocket contract được giữ tại [api/websocket.md](api/websocket.md).

## Latest/history separation

Latest state và alert state có thể được serving từ PostgreSQL local. Historical hourly data đọc từ Gold lakehouse qua query layer/backend. Dashboard không truy cập trực tiếp Kafka, S3 hoặc PostgreSQL.

## AI query boundary

AI chỉ nhận context đã xác thực và gọi predefined, parameterized tools như `list_farms`, `list_plots`, `get_plot_status`, `get_plot_metrics`, `get_weather_summary`, `list_alerts`, `explain_plot_status`, `get_activity_compliance`, `get_protocol` và `get_help`.

Không có `run_sql` tự do; AI không có credential S3/PostgreSQL và không được tự chọn `tenant_id`. Câu trả lời phải có `as_of`, dùng số liệu từ tool calls, trả `no_data` khi thiếu dữ liệu và `forbidden` cho dữ liệu ngoài quyền. LLM integration là optional/Planned cho Phase 1.
