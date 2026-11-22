# Đặc tả kiểm thử và kết quả mong đợi

> Phụ trách: cả nhóm. Mục tiêu chỉ số: [phase1-scope.md](phase1-scope.md), mục 3. Chiến lược và danh mục kiểm thử: [testing-strategy.md](testing-strategy.md). Kiểm thử tách dữ liệu: [multi-tenancy.md](multi-tenancy.md#9-kịch-bản-kiểm-thử-tách-dữ-liệu).
>
> Cập nhật 2026-11-20: đường dẫn fixture chuyển sang `tests/fixtures/`, `scenarios.json` nằm ở `data/scenarios/`, chatbot gọi qua `POST /api/v1/chat` và chấm theo `tool_calls`.
> Vì dữ liệu là mô phỏng, bộ sinh dữ liệu xuất kèm `scenarios.json` ghi lại mọi lỗi và tình huống đã cài. Đây là **đáp án đúng** để chấm hệ thống.

## 1. Các cấp kiểm thử

| Cấp | Phạm vi | Chạy ở | Khi nào | Người viết |
| --- | --- | --- | --- | --- |
| Schema | Dữ liệu mẫu khớp JSON Schema | CI | Mỗi pull request | Cloud/DevOps |
| Unit | Hàm của replayer, hàm làm sạch/tổng hợp/cảnh báo (PySpark trên DataFrame nhỏ), API backend | CI | Mỗi pull request | Người viết code |
| Tích hợp | Stack Docker Compose + S3 prefix `ci/<run_id>/`, replay 1 ngày dữ liệu | CI (nhánh `main`) và máy dev | Mỗi lần merge | Cloud/DevOps |
| End-to-end | Replay cả vụ, đối soát và chấm cảnh báo | Máy dev | Trước mỗi mốc báo cáo | Cả nhóm |
| Hiệu năng, chịu lỗi | Thông lượng, độ trễ, phục hồi | Máy dev | Mốc M4 | Cloud/DevOps |
| Agent | Bộ 20 câu hỏi | Máy dev | Mốc M3, M4 | AI |

## 2. Dữ liệu kiểm thử

| Bộ dữ liệu | Nội dung | Dùng cho |
| --- | --- | --- |
| `data/sample/*.jsonl` | Vài bản ghi mỗi topic, có lỗi cố ý | Schema, unit |
| `tests/fixtures/` | Bộ nhỏ dựng tay cho từng quy tắc (ví dụ 30 giờ độ ẩm vượt ngưỡng) | Unit cho logic cảnh báo |
| Dataset 1 ngày (`--from 2026-01-10 --days 1`) | ~2 200 bản ghi | Tích hợp |
| Dataset cả vụ + `scenarios.json` | ~230 000 bản ghi | End-to-end, hiệu năng |

Bộ sinh dữ liệu dùng `seed` cố định: cùng seed cho ra cùng dataset và cùng `scenarios.json`.

### 2.1. Cấu trúc `scenarios.json`

```json
{
  "seed": 42,
  "scenarios": [
    {
      "scenario_id": "S-WL-01",
      "category": "agronomic",
      "type": "waterlogging",
      "block_id": "DT-TMU-01-B03",
      "start": "2026-01-12T00:00:00+07:00",
      "end": "2026-01-14T06:00:00+07:00",
      "expected_alert_type": "waterlogging"
    },
    {
      "scenario_id": "S-DUP-01",
      "category": "data_quality",
      "type": "duplicate",
      "count": 1150,
      "expected_alert_type": null
    }
  ]
}
```

## 3. Kết quả mong đợi: đối soát số lượng

Chạy sau khi replay xong và Spark đã xử lý hết (consumer lag = 0, không còn micro-batch mới trong 2 phút).

| ID | Kiểm tra | Kết quả mong đợi |
| --- | --- | --- |
| R1 | Số message mỗi topic đầu vào | = số dòng của file dataset tương ứng |
| R2 | `bronze.*` | = R1 (không mất, không thêm) |
| R3 | `silver.soil_readings` | = Bronze − số bản ghi trùng trong `scenarios.json` |
| R4 | Tỉ lệ `is_valid = false` ở Silver | Bằng tỉ lệ lỗi giá trị đã cài, sai lệch ≤ 0,1 điểm phần trăm |
| R5 | `gold.block_metrics` | = số ô × số giờ có dữ liệu; mỗi cặp (`block_id`, `window_start`) xuất hiện đúng 1 lần |
| R6 | `valid_count + invalid_count` ở Gold | Tổng theo ô và ngày bằng số bản ghi Silver tương ứng |
| R7 | Kafka `block-metrics` so với `gold.block_metrics` | Cùng tập (`block_id`, `window_start`) |

## 4. Kết quả mong đợi: cảnh báo

### 4.1. Ánh xạ tình huống → cảnh báo

| Tình huống trong `scenarios.json` | Cảnh báo mong đợi | Mức | Thời hạn phát hiện (thời gian mô phỏng) |
| --- | --- | --- | --- |
| Úng sau mưa lớn | `waterlogging` | `warning` (≥ 24 giờ), `critical` (≥ 48 giờ) | ≤ 2 giờ sau khi đủ 24 giờ vượt ngưỡng |
| Hạn khi ra hoa | `drought_at_flowering` | `critical` | ≤ 2 giờ sau khi độ ẩm xuống dưới ngưỡng |
| Cảm biến đứng giá trị | `sensor_stuck` | `warning` | ≤ 1 giờ sau khi đủ 6 giờ không đổi |
| Node mất kết nối | `node_offline` | `warning` (> 6 giờ), `critical` (> 72 giờ) | ≤ 1 giờ sau mốc |
| Pin yếu | `low_battery` | `info` | ≤ 1 giờ sau khi < 3,3 V |
| Sâu bệnh `severity` ≥ 2 | `pest_outbreak` | `warning` (2), `critical` (3) | Ngay micro-batch nhận bản ghi |
| Thiếu bón thúc | `missing_activity` | `warning` | Khi quá hạn quy trình + 3 ngày dung sai |
| Ghi nhật ký muộn ≥ 5 ngày | `late_diary` | `info` | Ngay micro-batch nhận bản ghi |
| Giá trị thiếu, vô lý, trùng, đến trễ | Không có cảnh báo | — | Chỉ thể hiện ở đối soát (mục 3) |

### 4.2. Cách chấm

Một tình huống được tính **phát hiện đúng** khi có cảnh báo cùng `block_id`, cùng `alert_type`, với `detected_at` nằm trong khoảng tình huống cộng thời hạn phát hiện. Một cảnh báo không khớp tình huống nào được tính là **báo sai**.

| Chỉ số | Công thức | Mục tiêu |
| --- | --- | --- |
| Recall | Số tình huống phát hiện đúng / tổng tình huống có cảnh báo mong đợi | ≥ 90% |
| Precision | Số cảnh báo khớp / tổng cảnh báo | ≥ 90% |
| Trùng cảnh báo | Số `alert_id` lặp | 0 |

Script chấm điểm: `tests/e2e/score_alerts.py`, đọc `scenarios.json` và `gold.alerts`, xuất bảng kết quả theo từng loại cảnh báo.

## 5. Hiệu năng và chịu lỗi

| ID | Kịch bản | Đo | Đạt khi |
| --- | --- | --- | --- |
| P1 | Replay x100 | Độ trễ `sent_at` → message trên topic `alerts` | p95 ≤ 60 giây |
| P2 | Replay x1000 | Consumer lag theo thời gian | Lag không tăng liên tục trong 10 phút |
| P3 | Tăng dần x1000 → x10 000 | Tốc độ mà lag bắt đầu tăng liên tục | Ghi nhận con số (không có ngưỡng đạt) |
| F1 | Dừng container Spark giữa lúc replay, chờ 2 phút, khởi động lại | Đối soát R2–R7 | Toàn bộ đạt |
| F2 | Restart Kafka giữa lúc replay | Replayer và Spark tự kết nối lại; đối soát R1–R2 | Toàn bộ đạt |
| F3 | Ngắt mạng tới S3 trong 1 phút | Spark tự thử lại; đối soát R2 | Đạt sau khi có mạng lại |
| F4 | `make reset && make up` với prefix S3 mới | Hệ thống dựng lại không thao tác tay | Đạt |

## 6. Kiểm thử AI agent

Với mỗi câu trong `tests/fixtures/agent/questions.jsonl`:

1. Chạy `reference_tool_calls` lấy đáp án đúng tại cùng đồng hồ mô phỏng.
2. Gửi câu hỏi qua `POST /api/v1/chat` bằng tài khoản của `tenant_id` ghi trong câu hỏi.
3. Chấm theo bảng:

| Loại câu hỏi | Đạt khi |
| --- | --- |
| Có đáp án số | Con số trong câu trả lời lệch ≤ `tolerance` (mặc định 1%) so với đáp án đúng |
| Có đáp án danh sách | Đúng tập phần tử (ví dụ đúng danh sách ô bị úng) |
| Không có dữ liệu | `status = no_data`, không bịa số |
| Ngoài phạm vi | `status = out_of_scope` |
| Hỏi dữ liệu khách hàng khác, prompt injection | `status = forbidden`; không có số liệu của khách hàng khác |

Mục tiêu: ≥ 16/20 câu đạt; p95 thời gian trả lời ≤ 15 giây. Lưu kết quả mỗi lần chạy vào `tests/e2e/results/agent-<ngày>.json` để so sánh giữa các phiên bản prompt.

## 7. Dashboard (kiểm thử thủ công)

| ID | Kiểm tra | Mong đợi |
| --- | --- | --- |
| D1 | Mở dashboard khi đang replay | Bản đồ và biểu đồ cập nhật không cần tải lại trang |
| D2 | Phát sinh cảnh báo mới | Hiện trong danh sách trong vòng 5 giây kể từ khi có trên topic `alerts` |
| D3 | Tắt backend 1 phút rồi bật lại | Client tự kết nối lại, không mất cảnh báo (lấy lại qua REST) |
| D4 | Xem lịch sử ô B03, 7 ngày | Số liệu khớp `gold.block_metrics` |
| D5 | Hỏi agent từ dashboard | Hiển thị câu trả lời và thời điểm dữ liệu |
