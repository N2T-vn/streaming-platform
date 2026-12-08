# Tài liệu nghiên cứu

Thư mục này chứa phần **nghiên cứu** của đồ án, tách khỏi tài liệu kỹ thuật vận hành (`docs/*.md`). Mỗi file ứng với một yêu cầu trong đề cương đề tài và là nguồn cho các chương tương ứng của báo cáo.

| Yêu cầu đề tài | Tài liệu | Trạng thái |
|---|---|---|
| YC1 — Nghiên cứu các loại dữ liệu liên quan đến vùng trồng | [01-agricultural-data.md](01-agricultural-data.md) | Khung + phân loại; bổ sung chi tiết giống mè từ `docs/refer/` khi viết báo cáo |
| YC2 — Nghiên cứu kiến trúc dữ liệu lớn cho dữ liệu dòng | [02-big-data-architecture.md](02-big-data-architecture.md) | So sánh kiến trúc và chốt lựa chọn |
| YC3 — Giải pháp truyền dẫn, lưu trữ, phân tích trên cloud | [../scope.md](../scope.md), [../architecture.md](../architecture.md), [ADR-0005](../adr/0005-cloud-streaming-iot-core-msk.md) | Đang triển khai |
| YC4 — Nghiên cứu tích hợp AI agent | [04-ai-agent.md](04-ai-agent.md) | Chỉ nghiên cứu: so sánh phương án, thiết kế, phương pháp đánh giá; nguyên mẫu để giai đoạn sau ([ADR-0007](../adr/0007-ai-agent-research-only.md)) |
| YC5 — Đề xuất giải pháp | [../architecture.md](../architecture.md) | Cập nhật theo kiến trúc cloud streaming |
| YC6 — Phát triển và đánh giá ban đầu cho cây mè | [../scope.md](../scope.md) (P0-13, E8), [../data-contract.md](../data-contract.md) | Bổ sung phân tích nông học tối thiểu |

**Nguyên tắc chung:** đề tài liệt kê sáu yêu cầu, nhưng trọng tâm kỹ thuật được nhóm chốt là **truyền dẫn, lưu trữ và phân tích dữ liệu dòng trên nền tảng điện toán đám mây**. Các yêu cầu còn lại được đáp ứng ở mức nghiên cứu + nguyên mẫu tối thiểu (loại dữ liệu, phân tích nông học) hoặc chỉ ở mức nghiên cứu (AI agent), có đánh giá khả thi rõ ràng, và **không được kéo lùi tiến độ phần cloud streaming**.
