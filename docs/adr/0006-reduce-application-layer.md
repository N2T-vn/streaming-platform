# ADR-0006: Giản lược lớp ứng dụng, bỏ PostgreSQL và website khỏi P0

- **Trạng thái:** Accepted — Supersedes [ADR-0004](0004-operational-postgresql.md)
- **Ngày:** 2026-11-30
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Trọng tâm đồ án được chốt là truyền dẫn, lưu trữ và phân tích dữ liệu dòng trên cloud. Website, xác thực người dùng và PostgreSQL serving (ADR-0004) chiếm nhiều công sức nhưng không đóng góp vào câu hỏi nghiên cứu.

## Quyết định

- Không xây website, xác thực người dùng hay PostgreSQL serving trong P0.
- Kết quả được khai thác qua **query CLI/notebook** và **AI agent tool-calling** đọc trực tiếp Gold + dữ liệu tham chiếu.
- Registry farm/block/thiết bị giữ dạng file tham chiếu trong `data/reference/`.
- Code demo cũ (`services/backend`, `services/dashboard`) được giữ làm tham khảo, không thuộc phạm vi nghiệm thu.

## Hệ quả

- **Tích cực:** dồn công sức vào pipeline cloud và thí nghiệm; Spark chỉ ghi một nơi (Delta), không cần đồng bộ sang PostgreSQL.
- **Tiêu cực:** không có trạng thái mới nhất độ trễ thấp; demo trực quan hạn chế; registry dạng file chưa có ràng buộc dữ liệu.

## Điều kiện xem xét lại

- P0 hoàn thành sớm và cần viewer read-only cho demo (P1).
- Phase 2 có người dùng thật cần quản lý tài khoản và thiết bị.
