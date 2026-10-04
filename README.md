# Agricultural Streaming Data Platform

Nền tảng truyền tải, lưu trữ và phân tích dữ liệu streaming từ vùng trồng nông nghiệp (đồ án chuyên ngành, HCMUT).

## Kiến trúc

```
Replayer → Kafka → Spark Structured Streaming → Parquet (object storage S3) → Dashboard / AI agent
```

Chi tiết: [docs/architecture.md](docs/architecture.md) · Schema dữ liệu: [docs/schema.md](docs/schema.md)

## Yêu cầu

- Docker Engine / Docker Desktop với Docker Compose v2 (Windows: chạy qua WSL2)
- Cấp cho Docker tối thiểu 6–8 GB RAM
- GNU Make

## Bắt đầu nhanh

```bash
make init        # tạo .env từ .env.example
make up          # dựng stack
make ps          # kiểm tra trạng thái (kafka-init, minio-init phải "Exited (0)")
make test-kafka  # gửi và nhận thử 1 message
```

| Thành phần | Địa chỉ |
| --- | --- |
| Kafka (từ máy host) | `localhost:9092` |
| Kafka (từ container) | `kafka:29092` |
| Kafka UI | http://localhost:8081 |
| Object storage API | http://localhost:9000 |
| Object storage console | http://localhost:9001 |

Dừng: `make down` (giữ dữ liệu) · Xóa sạch: `make reset` · Tất cả lệnh: `make help`

## Cấu trúc repository

| Thư mục | Nội dung | Phụ trách |
| --- | --- | --- |
| `infra/` | docker-compose, script khởi tạo, cấu hình giám sát | Cloud/DevOps |
| `services/replayer/` | Giả lập streaming từ dataset | FullStack |
| `services/backend/` | API cho dashboard | FullStack |
| `services/dashboard/` | Website dashboard | FullStack |
| `services/spark-jobs/` | Logic xử lý streaming | AI (logic), Cloud/DevOps (image) |
| `services/agent/` | AI agent | AI |
| `data/` | Dataset (không commit file lớn) | AI |
| `docs/` | Kiến trúc, schema, quyết định kỹ thuật | Cả nhóm |

## Ghi chú về image object storage

Từ 10/2025, MinIO ngừng phát hành Docker image cho bản community. Mặc định repo dùng bản mirror cuối cùng trên `quay.io` (không còn được cập nhật, chấp nhận được cho môi trường local). Có thể đổi `MINIO_IMAGE` trong `.env` sang một image S3-compatible khác; script khởi tạo dùng AWS CLI nên không phụ thuộc vào MinIO.

Đóng góp: xem [CONTRIBUTING.md](CONTRIBUTING.md).
