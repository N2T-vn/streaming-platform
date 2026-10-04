# Kiến trúc hệ thống

> Phụ trách: Cloud/DevOps. Cập nhật khi có thay đổi thành phần hoặc luồng dữ liệu.

## Luồng dữ liệu

1. Replayer đọc dataset đã làm sạch và phát từng bản ghi vào topic `sensor-raw` theo trình tự thời gian.
2. Spark Structured Streaming đọc `sensor-raw`, làm sạch, tổng hợp và phát hiện bất thường.
3. Dữ liệu đã xử lý ghi dạng Parquet vào bucket `processed`; checkpoint ghi vào bucket `checkpoints`.
4. Kết quả tổng hợp ghi vào topic `sensor-aggregated` cho dashboard thời gian thực.
5. AI agent truy vấn dữ liệu trong `processed` để trả lời người dùng.

## Kafka topics

| Topic | Bên ghi | Bên đọc | Key |
| --- | --- | --- | --- |
| `sensor-raw` | Replayer | Spark | _chờ chốt schema_ |
| `sensor-aggregated` | Spark | Backend | _chờ chốt schema_ |

## Buckets

| Bucket | Nội dung |
| --- | --- |
| `raw` | Dữ liệu gốc (tùy chọn lưu) |
| `processed` | Parquet đã xử lý, phân vùng theo vùng trồng và ngày |
| `checkpoints` | Spark checkpoint |

## Quyết định kỹ thuật

| Ngày | Quyết định | Lý do |
| --- | --- | --- |
| | | |
