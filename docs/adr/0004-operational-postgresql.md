# ADR-0004: PostgreSQL cho dữ liệu vận hành và serving ban đầu

- **Trạng thái:** Superseded by [ADR-0006](0006-reduce-application-layer.md)
- **Ngày:** 2026-11-20
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Ngoài dữ liệu phân tích trong lakehouse, nền tảng cần lưu khách hàng, người dùng, trang trại, ô, sổ đăng ký thiết bị, cấu hình cảnh báo, trạng thái xác nhận cảnh báo, phiên chat, và **trạng thái mới nhất của mỗi ô** để dashboard hiển thị nhanh. Đọc trạng thái mới nhất trực tiếp từ Delta trên S3 có độ trễ cao và tốn request.

## Quyết định

Dùng **PostgreSQL** (chạy trong Docker ở Phase 1) cho:

- dữ liệu vận hành: `tenants`, `users`, `memberships`, `farms`, `plots`, `devices`, `alert_settings`, `alert_actions`, phiên chat;
- trạng thái phục vụ: `plot_latest_state`, `alerts`, do Spark upsert trong `foreachBatch`.

Truy vấn lịch sử vẫn đọc Gold qua DuckDB. Không dùng DynamoDB làm serving store trong Phase 1.

## Lý do

- Dữ liệu vận hành có quan hệ và cần ràng buộc (khóa ngoại, duy nhất); SQL phù hợp.
- Một hệ quản trị cho cả metadata và trạng thái mới nhất, nhóm quen thuộc, chạy local dễ.
- Có Row-Level Security nếu cần tăng cường tách dữ liệu.
- Lượng dữ liệu serving nhỏ (mỗi ô một dòng trạng thái mới nhất).

## Hệ quả

- **Tích cực:** dashboard đọc trạng thái hiện tại nhanh; sổ đăng ký thiết bị có ràng buộc dữ liệu.
- **Tiêu cực:**
  - Thêm một thành phần có trạng thái phải sao lưu và di chuyển schema (migration).
  - Spark ghi vào hai nơi (Delta và PostgreSQL); ghi PostgreSQL phải idempotent (upsert theo khóa) vì micro-batch có thể chạy lại.
  - Trạng thái trong PostgreSQL là bản dẫn xuất; nếu lệch với Gold, Gold là nguồn đúng và PostgreSQL được dựng lại.
  - Phase 1 chạy PostgreSQL không HA.

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| Chỉ đọc Delta cho mọi thứ | Độ trễ và chi phí request cho trạng thái mới nhất; không phù hợp dữ liệu vận hành cần cập nhật từng dòng |
| DynamoDB | Thêm dịch vụ AWS; mô hình truy vấn hạn chế cho dữ liệu quan hệ; chưa có số liệu cho thấy cần |
| Redis cho trạng thái mới nhất | Thêm thành phần; vẫn cần cơ sở dữ liệu quan hệ cho metadata |
| Cơ sở dữ liệu chuỗi thời gian (TimescaleDB, InfluxDB) | Trùng vai trò với Gold; chỉ xem xét nếu benchmark truy vấn lịch sử không đạt |

## Điều kiện xem xét lại

- Độ trễ truy vấn lịch sử qua DuckDB không đạt mục tiêu → cân nhắc lưu thêm dữ liệu lịch sử gần (ví dụ 7 ngày) vào PostgreSQL hoặc store khác.
- Lưu lượng ghi trạng thái từ Spark vượt khả năng một instance PostgreSQL.
- Phase 2 cần HA → cân nhắc Amazon RDS.
