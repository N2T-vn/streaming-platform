# Chiến lược kiểm thử

> Phụ trách: cả nhóm. Tài liệu này định nghĩa **kiểm thử gì, ở đâu, đạt khi nào**. Kết quả mong đợi chi tiết (công thức đối soát, ánh xạ tình huống → cảnh báo, cách chấm): [test-spec.md](test-spec.md). Kịch bản tách dữ liệu: [multi-tenancy.md](multi-tenancy.md#9-kịch-bản-kiểm-thử-tách-dữ-liệu).

## 1. Cấu trúc thư mục kiểm thử

| Thư mục | Nội dung |
| --- | --- |
| `tests/contracts/` | Kiểm tra dữ liệu mẫu và message thật khớp JSON Schema, OpenAPI |
| `tests/unit/` | Unit test theo từng service (hoặc đặt trong `services/<tên>/tests/`, quyết định khi có code) |
| `tests/integration/` | Kafka + Spark + S3 + PostgreSQL với dữ liệu 1 ngày |
| `tests/e2e/` | Replay cả vụ, đối soát, chấm cảnh báo, hiệu năng, phục hồi |
| `tests/fixtures/` | Bộ dữ liệu nhỏ dựng tay cho từng quy tắc; bộ câu hỏi chatbot |
| `tests/expected/` | Kết quả mong đợi đã duyệt (ví dụ bảng đối soát chuẩn cho seed 42) |
| `data/scenarios/` | `scenarios.json` do generator sinh |

## 2. Danh mục kiểm thử

| ID | Nhóm | Kiểm thử | Kết quả mong đợi | Chạy ở | Bắt buộc trong CI |
| --- | --- | --- | --- | --- | --- |
| T01 | JSON Schema | `data/sample/*.jsonl` hợp lệ; bản ghi lỗi cố ý bị bắt | Toàn bộ hợp lệ; mẫu âm bị từ chối | CI | **Có** (đang chạy) |
| T02 | Dataset | Số bản ghi mỗi ô/ngày, tỉ lệ lỗi, thứ tự, `scenarios.json` khớp dataset | Sai lệch tỉ lệ lỗi ≤ 0,1 điểm %; cùng seed → cùng checksum | CI (dataset 1 ngày) | Có, khi có generator |
| T03 | Kafka | Số message mỗi topic = số dòng dataset; phân bố theo key | Khớp tuyệt đối | Integration | Có (Stage 3) |
| T04 | Spark transform | Hàm làm sạch, tổng hợp, quy tắc cảnh báo trên DataFrame nhỏ | Khớp `tests/expected/` | CI (PySpark local) | Có, khi có code |
| T05 | Bronze/Silver/Gold | Đối soát R1–R7 trong [test-spec.md](test-spec.md#3-kết-quả-mong-đợi-đối-soát-số-lượng) | Toàn bộ đạt | E2E | Không (chạy trước mốc) |
| T06 | Delta Lake | Ghi bằng Spark, đọc bằng DuckDB `delta_scan` trong lúc Spark đang ghi | Không đọc được dữ liệu dở dang; số dòng nhất quán | Integration | Có (Stage 4) |
| T07 | Trùng, trễ | Bản ghi trùng `event_id`; bản ghi trễ ≤ 2 giờ và > 2 giờ event time | Trùng bị loại; trễ ≤ 2 giờ được tính; > 2 giờ bị bỏ và được đếm | Unit + E2E | Có (phần unit) |
| T08 | Phục hồi | Dừng Spark giữa chừng, restart Kafka, mất mạng S3 1 phút | Đối soát vẫn đạt | E2E | Không |
| T09 | Tách dữ liệu | MT-01 → MT-10 | 0 rò rỉ | Integration + E2E | **Có**, khi có backend |
| T10 | Backend API | Đúng hợp đồng [api-contracts.md](api-contracts.md); mã lỗi; phân trang | Response khớp schema | CI | Có, khi có backend |
| T11 | Chatbot grounding | 20 câu hỏi đánh giá | ≥ 16/20 đạt; 100% câu `forbidden` bị từ chối; mọi con số truy được về `tool_calls` | Máy dev | Không (tốn chi phí LLM); câu `forbidden` chạy với LLM giả lập trong CI |
| T12 | Độ trễ end-to-end | `sent_at` → topic `alerts`; Gold → WebSocket | p95 ≤ 60 giây; ≤ 5 giây | E2E | Không |
| T13 | Tải | Tăng tốc độ replay x1000 → x10 000 | Ổn định ở x1000; ghi nhận giới hạn | E2E | Không |

## 3. Ba thang đo thời gian khi replay tăng tốc

Khi replay ở tốc độ x1000, một giây giờ thật tương ứng ~16,7 phút event time. Báo cáo phải tách rõ:

| Đại lượng | Thang | Đo bằng | Mục tiêu |
| --- | --- | --- | --- |
| Độ trễ xử lý | Giờ thật | Thời điểm message xuất hiện trên topic đầu ra − `sent_at` | p95 ≤ 60 giây |
| Độ trễ theo event time của dữ liệu | Event time | Đặc tính của dataset (bản ghi đến muộn cố ý) | Watermark 2 giờ xử lý được |
| Độ tươi dữ liệu | Event time | Vị trí hiện tại của replayer − đồng hồ mô phỏng | Ghi nhận; ở x1000, 60 giây giờ thật ≈ 16,7 giờ event time |
| Thời hạn phát hiện cảnh báo | Event time | `detected_at` − thời điểm điều kiện thỏa | Theo [test-spec.md](test-spec.md#41-ánh-xạ-tình-huống--cảnh-báo) |

Thời hạn phát hiện tính bằng event time nên không phụ thuộc tốc độ replay; độ trễ xử lý tính bằng giờ thật nên không phụ thuộc dữ liệu.

## 4. Kiểm thử chạy trong CI

| Stage ([ci-cd.md](ci-cd.md)) | Kiểm thử |
| --- | --- |
| 0 | T01 (đang có) |
| 1 | T02 (dataset nhỏ), T04, T07 (unit), T10, T11 (câu `forbidden`, LLM giả lập) |
| 3 | T03, T09 (khi có backend) |
| 4 | T06 |

T05, T08, T12, T13 và T11 đầy đủ chạy thủ công trên máy dev trước mỗi mốc báo cáo; kết quả lưu ở `tests/expected/` hoặc báo cáo mốc.
