# Spark image (Planned)

> Phụ trách: Cloud/DevOps. **Chưa có Dockerfile.** Tài liệu mô tả image dự kiến và yêu cầu tương thích.

## Mục đích

Một image dùng chung để chạy mọi streaming query (Bronze, Silver, Gold) trong **một** Spark application, chế độ local, trong Docker Compose và trên EC2 demo.

## Thành phần dự kiến

| Thành phần | Yêu cầu |
| --- | --- |
| Base | Image Spark chính thức (dòng 3.5) có Python 3.11 và Java 17 |
| Delta Lake | `delta-spark` khớp với dòng Spark ([bảng tương thích của Delta Lake](https://docs.delta.io/latest/releases.html)) |
| Kafka connector | `spark-sql-kafka-0-10` cùng phiên bản Spark và Scala |
| S3 | `hadoop-aws` khớp phiên bản Hadoop trong image + AWS SDK tương ứng |
| PostgreSQL | JDBC driver PostgreSQL (đọc sổ đăng ký thiết bị, ghi trạng thái phục vụ) |
| Python | Thư viện cho logic Silver/Gold, ghim phiên bản trong `requirements.txt` |

Các JAR được **đóng sẵn trong image**, không tải bằng `--packages` lúc chạy, để image chạy được khi không có mạng tới Maven và để phiên bản cố định.

## Yêu cầu tương thích

1. Phiên bản Spark, Scala, `delta-spark`, `hadoop-aws`, AWS SDK phải được chốt thành một bộ và ghi trong file này trước khi viết job.
2. PySpark trên máy dev (dùng khi AI phát triển logic) phải **trùng** phiên bản Spark trong image.
3. Extension `delta` của DuckDB (backend) phải đọc được bảng do phiên bản `delta-spark` đã chọn ghi ra; kiểm thử T06 trong [testing-strategy.md](../../docs/testing-strategy.md).
4. Mỗi lần nâng cấp một thành phần trong bộ trên cần một PR riêng có chạy lại kiểm thử tích hợp.

## Cấu hình chạy

| Cấu hình | Giá trị dự kiến | Nguồn |
| --- | --- | --- |
| S3A | `fs.s3a.aws.credentials.provider` mặc định (biến môi trường local, instance role trên EC2) | `.env` / IAM |
| Đường dẫn bảng | `s3a://${LAKEHOUSE_BUCKET}/${LAKEHOUSE_PREFIX}/...` | `.env` |
| Checkpoint | `s3a://.../checkpoints/<query_name>/` | Cố định theo tên query |
| Trigger | 30 giây (Bronze), 60 giây (Silver/Gold) | Biến môi trường |
| Bộ nhớ driver | Chốt sau khi đo; dự kiến 2–4 GB | Biến môi trường |

## Câu hỏi mở

- Bộ phiên bản cụ thể (Spark 3.5.x / Delta 3.x / Hadoop 3.3.x) – chốt ở task đầu tiên của Cloud/DevOps.
- Chạy mọi query trong một container hay tách Bronze ra container riêng để khởi động lại độc lập?
