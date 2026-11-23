# Quy ước đóng góp

> Quy trình nhánh, review, bàn giao và Definition of Done: [docs/development-guide.md](docs/development-guide.md). Mục dưới đây là quy ước kỹ thuật cho từng service.

## Yêu cầu bắt buộc với mọi service

1. Có `Dockerfile` trong thư mục service, build được độc lập.
2. Mọi cấu hình đọc từ **biến môi trường**. Không hardcode `localhost`, port, credential. Thêm biến mới vào `.env.example` kèm giá trị mẫu.
3. Có **health check** (endpoint HTTP hoặc lệnh kiểm tra).
4. Không commit secret hoặc file `.env`.

Khi service sẵn sàng tích hợp, báo Cloud/DevOps để thêm vào `infra/docker-compose.yml`.

## Địa chỉ dùng bên trong container

- Kafka: `kafka:29092`
- Lakehouse: `s3://${LAKEHOUSE_BUCKET}/${LAKEHOUSE_PREFIX}/` (Delta Lake trên Amazon S3); đọc bằng Delta (`delta_scan` trong DuckDB), không đọc trực tiếp file Parquet

## Schema dữ liệu

`docs/data-contract.md` và các file trong `schemas/` là hợp đồng chung. Mọi thay đổi schema phải được thống nhất trong nhóm **trước** khi merge.

## Git workflow

- Không push trực tiếp lên `main`; tạo branch theo dạng `<role>/<mô-tả>`, ví dụ `devops/kafka-init`, `fullstack/replayer`, `ai/schema`.
- Mở Pull Request, CI phải xanh và có ít nhất 1 thành viên review.
- Commit message ngắn gọn, mô tả việc đã làm.
