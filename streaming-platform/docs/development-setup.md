# Thiết lập môi trường phát triển

> Phụ trách: Cloud/DevOps. Các mục ghi **(chưa có)** là thành phần đã lên kế hoạch nhưng chưa có trong repo; lệnh tương ứng là placeholder.

## 1. Công cụ cần cài

| Công cụ | Phiên bản gợi ý | Kiểm tra | Ghi chú |
| --- | --- | --- | --- |
| Git | ≥ 2.40 | `git --version` | Windows: cấu hình `core.autocrlf=input`; repo đã có `.gitattributes` giữ LF cho script |
| Docker Desktop / Docker Engine + Compose v2 | Compose ≥ 2.20 | `docker compose version` | Cấp tối thiểu 8 GB RAM cho Docker khi chạy cả Spark |
| WSL2 (chỉ Windows) | Ubuntu 22.04+ | `wsl -l -v` | Clone repo **trong** filesystem của WSL, không trong `/mnt/c` |
| GNU Make | | `make --version` | |
| Python | 3.11 | `python3 --version` | Phiên bản chính xác chốt cùng image Spark ([infra/spark/README.md](../infra/spark/README.md)) |
| Java | 17 | `java -version` | Chỉ cần nếu chạy PySpark ngoài container |
| AWS CLI v2 | | `aws --version` | |
| Terraform | ≥ 1.10 | `terraform version` | Chỉ Cloud/DevOps cần chạy; ≥ 1.10 để khóa state bằng S3 |
| VS Code | | | Extension gợi ý: Python, Docker, YAML, Markdown Mermaid, HashiCorp Terraform |

## 2. Lấy mã nguồn

```bash
git clone <repo-url> streaming-platform
cd streaming-platform
make init            # tạo .env từ .env.example
```

Quy ước nhánh và pull request: [team-workflow.md](team-workflow.md).

## 3. Cấu hình môi trường (`.env`)

| Nhóm biến | Ví dụ | Ai cung cấp |
| --- | --- | --- |
| Kafka, topic | `KAFKA_VERSION`, `TOPICS` | Có sẵn trong `.env.example` |
| Mạng | `BIND_IP=127.0.0.1` | Có sẵn |
| Lakehouse | `AWS_REGION`, `LAKEHOUSE_BUCKET`, `LAKEHOUSE_PREFIX=dev-<tên>` | Cloud/DevOps gửi tên bucket |
| Credential AWS | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Cloud/DevOps cấp riêng cho từng người |
| PostgreSQL **(chưa có)** | `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | Placeholder trong `.env.example` |
| LLM **(chưa có)** | `LLM_API_KEY` | AI |

`.env` không bao giờ được commit (đã có trong `.gitignore`). Không gửi credential qua chat nhóm công khai.

## 4. Local và AWS

```
Máy dev ──── Docker Compose: Kafka, (PostgreSQL, Spark, backend, AI – chưa có)
   │
   └──── Internet ──── Amazon S3 (lakehouse, prefix dev-<tên>/)
```

- Mọi thứ chạy local trừ lakehouse. Spark cần mạng ra internet để ghi S3.
- Mỗi người dùng prefix riêng `dev-<tên>` để không ghi đè dữ liệu của nhau.
- Kiểm tra quyền S3: `make check-s3`.

## 5. Lệnh thường dùng

| Lệnh | Tác dụng | Trạng thái |
| --- | --- | --- |
| `make help` | Liệt kê lệnh | Có |
| `make up` / `make down` | Dựng / dừng stack | Có (hiện chỉ Kafka) |
| `make reset` | Dừng và xóa dữ liệu Kafka local (không đụng S3) | Có |
| `make ps`, `make logs SERVICE=kafka` | Trạng thái, log | Có |
| `make topics`, `make test-kafka` | Liệt kê topic, gửi/nhận thử | Có |
| `make validate-schemas`, `make validate-api` | Kiểm tra schema mẫu, OpenAPI | Có |
| `make check-s3` | Kiểm tra credential S3 | Có |
| `make generate`, `make replay SPEED=1000` | Sinh dữ liệu, phát lại | Chưa có |
| `make spark-up`, `make seed-db` | Chạy Spark jobs, nạp dữ liệu PostgreSQL | Chưa có |

## 6. Xử lý sự cố thường gặp

| Triệu chứng | Nguyên nhân thường gặp | Cách kiểm tra / xử lý |
| --- | --- | --- |
| `kafka-init` thoát với lỗi `$'\r': command not found` | Script bị đổi sang CRLF trên Windows | `git config core.autocrlf input`, clone lại; kiểm tra `file infra/scripts/*.sh` |
| Client trên máy host không kết nối được Kafka | Dùng sai listener | Từ host dùng `localhost:9092`, từ container dùng `kafka:29092` |
| Port đã bị chiếm | Service khác dùng 9092/8081 | Đổi `KAFKA_EXTERNAL_PORT`, `KAFKA_UI_PORT` trong `.env` |
| `make check-s3` báo `AccessDenied` | Sai prefix hoặc policy | Prefix phải bắt đầu bằng `dev`; xem `infra/aws/iam-policy-dev.json` |
| `make check-s3` báo `InvalidAccessKeyId` | Key sai hoặc đã bị vô hiệu hóa | Xin Cloud/DevOps cấp lại |
| Container bị dừng đột ngột | Thiếu RAM | `docker stats`; tăng RAM cho Docker |
| Spark ghi S3 rất chậm | Trigger quá ngắn, nhiều file nhỏ | Xem [architecture.md](architecture.md#53-quy-tắc-ghi-delta-trên-s3) |

Lệnh chẩn đoán:

```bash
docker compose -f infra/docker-compose.yml --env-file .env -p streaming ps -a
docker compose -f infra/docker-compose.yml --env-file .env -p streaming logs --tail=100 kafka
aws sts get-caller-identity
aws s3 ls "s3://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX/"
```
