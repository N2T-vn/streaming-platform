# replayer

**Phụ trách:** FullStack

Đọc dataset đã làm sạch và phát từng bản ghi vào Kafka theo trình tự thời gian, có hệ số tăng tốc.

Generator ghi `sent_at` theo đồng hồ thực ngay trước khi gửi Kafka. `send_time` chỉ điều khiển lịch phát, còn `measured_at`, `observed_at` và `performed_at` là thời gian sự kiện mô phỏng. Tái lập dữ liệu bằng `--seed`, `--start-at` và `--send-start-at`. Có thể dùng `--write-dir` cùng `--dry-run` để tạo fixture JSONL mà không cần Kafka.

## Kịch bản ground truth (`--scenario`)

| Kịch bản | Nội dung |
|---|---|
| `normal` (mặc định) | Đường cong độ ẩm ngày bình thường; dữ liệu giống hệt các phiên bản trước với cùng seed |
| `agronomic-alerts` | Tick 4–15: `DT-TMU-01-B01` giữ độ ẩm ~22% (khô hạn khi đang ra hoa), `DT-CLA-02-B02` giữ ~52% (úng). Cần `--ticks >= 16` và `--start-at` trong vụ |

Kịch bản chỉ thay mức độ ẩm của ô bị chọn, vẫn dùng cùng chuỗi số ngẫu nhiên, nên mọi giá trị khác giống kịch bản `normal`. Khi có `--write-dir`, Generator ghi thêm `ground-truth.json` mô tả bất thường đã chèn.

```powershell
python services/replayer/generator.py --dry-run --scenario agronomic-alerts --ticks 16 --seed 42 `
  --start-at 2026-01-10T08:00:00+07:00 --send-start-at 2026-01-10T08:00:00+07:00 --write-dir data/scenarios/agronomic-alerts
```

Kết quả B1 mong đợi: [tests/expected/scenario-agronomic-alerts-seed-42.json](../../tests/expected/scenario-agronomic-alerts-seed-42.json).

Yêu cầu trước khi tích hợp: xem [CONTRIBUTING.md](../../CONTRIBUTING.md).
