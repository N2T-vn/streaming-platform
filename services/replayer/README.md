# replayer

**Phụ trách:** FullStack

Đọc dataset đã làm sạch và phát từng bản ghi vào Kafka theo trình tự thời gian, có hệ số tăng tốc.

Generator ghi `sent_at` theo đồng hồ thực ngay trước khi gửi Kafka. `send_time` chỉ điều khiển lịch phát, còn `measured_at`, `observed_at` và `performed_at` là thời gian sự kiện mô phỏng. Tái lập dữ liệu bằng `--seed`, `--start-at` và `--send-start-at`. Có thể dùng `--write-dir` cùng `--dry-run` để tạo fixture JSONL mà không cần Kafka.

Yêu cầu trước khi tích hợp: xem [CONTRIBUTING.md](../../CONTRIBUTING.md).
