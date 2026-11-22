# Kế hoạch triển khai

> Phụ trách: Cloud/DevOps. **Chưa có script triển khai nào trong repo**; tài liệu này mô tả các giai đoạn dự kiến.

## Tổng quan các giai đoạn

| Giai đoạn | Compute | Lưu trữ | Mục đích | Trạng thái |
| --- | --- | --- | --- | --- |
| 1. Local | Docker Compose trên máy dev | Kafka volume local | Phát triển từng thành phần | Một phần (Kafka) |
| 2. Local + S3 | Docker Compose trên máy dev | Amazon S3 (prefix `dev-*`) + PostgreSQL local | Chạy pipeline đầy đủ | Planned |
| 3. Demo EC2 (tùy chọn) | Docker Compose trên một EC2 | Amazon S3 (prefix `demo/`) + PostgreSQL trên EC2 | Demo Phase 1 qua trình duyệt | Planned (Optional) |
| 4. Phase 2 | Theo [phase2-roadmap.md](phase2-roadmap.md) | | | Định hướng |

## Giai đoạn 1 – Local

- `make up` dựng Kafka; các service khác thêm dần vào `infra/docker-compose.yml`.
- Dữ liệu Kafka nằm trong Docker volume; `make reset` xóa.
- Không cần AWS.

## Giai đoạn 2 – Local Docker kết nối Amazon S3

| Hạng mục | Thiết lập |
| --- | --- |
| Hạ tầng AWS | Terraform tạo bucket, IAM ([infra/aws/README.md](../infra/aws/README.md)) |
| Ranh giới môi trường | Mỗi dev một prefix `dev-<tên>/`; CI dùng `ci/<run_id>/` |
| Lưu trữ bền vững | Lakehouse trên S3; checkpoint Spark trên S3; PostgreSQL trong Docker volume |
| Secret | Access key trong `.env` của từng máy |
| Khôi phục | Xóa checkpoint + bảng Silver/Gold → xử lý lại từ Bronze; PostgreSQL dựng lại bằng migration + seed + xử lý lại |

## Giai đoạn 3 – Demo trên EC2 (tùy chọn)

```
Internet ── Security group (chỉ 443 hoặc 80 từ IP nhóm) ── EC2
                                                          └── Docker Compose: Kafka, Spark, PostgreSQL, backend, AI, dashboard
EC2 ── instance role ── Amazon S3 (prefix demo/)
```

| Hạng mục | Thiết lập dự kiến |
| --- | --- |
| Máy | Một EC2 ~4 vCPU / 16 GB RAM, EBS gp3; kích thước chốt sau khi đo RAM ở giai đoạn 2 |
| Truy cập S3 | Instance role, không dùng access key |
| Mạng | Chỉ mở port web; Kafka, PostgreSQL, Spark UI chỉ trong máy; quản trị qua SSM Session Manager thay vì mở SSH |
| Secret | Biến môi trường từ SSM Parameter Store hoặc file `.env` tạo khi triển khai, không nằm trong image |
| Dữ liệu bền vững | S3 cho lakehouse; EBS cho PostgreSQL và Kafka; snapshot EBS trước mỗi lần demo |
| Triển khai | Kéo image từ registry, `docker compose up -d`; cụ thể quyết định ở Stage 5 [ci-cd.md](ci-cd.md) |
| Rollback | Giữ tag image của lần triển khai trước; quay lại bằng cách đổi tag và `up -d`; dữ liệu S3 không bị ảnh hưởng bởi rollback ứng dụng |
| Chi phí | Chỉ bật EC2 khi demo; dừng instance sau demo |

Đây là môi trường demo: một máy, không HA, không tự mở rộng.

## Giai đoạn 4 – Phase 2

Kiến trúc cloud Phase 2 được quyết định dựa trên số liệu đo ở Phase 1 (thông lượng, độ trễ truy vấn, chi phí). Các hướng cần nghiên cứu khả thi: [phase2-roadmap.md](phase2-roadmap.md).

## Câu hỏi mở

| ID | Câu hỏi |
| --- | --- |
| D-1 | Registry cho image: GitHub Container Registry hay Amazon ECR? |
| D-2 | HTTPS cho demo EC2: cần tên miền và chứng chỉ, hay chỉ demo qua HTTP với IP giới hạn? |
| D-3 | PostgreSQL trên EC2 hay RDS cho demo? (RDS tăng chi phí, giảm việc vận hành) |
