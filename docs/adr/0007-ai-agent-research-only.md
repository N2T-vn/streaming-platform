# ADR-0007: AI agent dừng ở mức nghiên cứu trong đồ án chuyên ngành

- **Trạng thái:** Accepted — bổ sung [ADR-0006](0006-reduce-application-layer.md) (phần "AI agent tool-calling")
- **Ngày:** 2026-12-08
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Đề cương yêu cầu "*nghiên cứu giải pháp tích hợp AI agent trong giải pháp*" (YC4). Bản phạm vi trước đặt P0-14 là một agent CLI tối thiểu có tool tests và bộ câu hỏi đánh giá (E9). Thời hạn nộp là 21/12/2026; phần cloud streaming (IoT Core → MSK → Spark → Delta trên S3) đã chạy, nhưng các thí nghiệm E1–E8, chi phí, runbook và báo cáo vẫn còn phải làm.

## Quyết định

- YC4 được đáp ứng ở **mức nghiên cứu**: so sánh phương án tích hợp, chọn tool-calling agent chỉ đọc, đặc tả lớp tool và quy tắc cách ly tenant, đặc tả phương pháp đánh giá E9 ([research/04-ai-agent.md](../research/04-ai-agent.md), [interfaces.md](../interfaces.md) mục 3).
- **Không triển khai nguyên mẫu** agent, không chọn nhà cung cấp LLM và không chạy E9 trong đồ án chuyên ngành.
- Nguyên mẫu và E9 chuyển sang giai đoạn luận văn tốt nghiệp.

## Lý do

- Câu chữ của đề cương là "nghiên cứu", không bắt buộc nguyên mẫu.
- Agent không nằm trên đường găng và không phải đối tượng của câu hỏi nghiên cứu chính (cloud streaming); thời gian còn lại ưu tiên cho thí nghiệm và báo cáo.
- Thiết kế đã đủ chi tiết để triển khai sau mà không phải nghiên cứu lại.

## Hệ quả

- **Tích cực:** dồn công sức cho E1–E8, chi phí và báo cáo; không phát sinh chi phí và quản lý khóa API cho LLM.
- **Tiêu cực:** chưa có bằng chứng thực nghiệm rằng agent trả lời đúng và không rò rỉ chéo tenant; báo cáo phải trình bày rõ đây là thiết kế chưa được kiểm chứng.
- Tenant isolation ở tầng khai thác được chứng minh qua query CLI (E7), không qua agent.

## Điều kiện xem xét lại

- Giảng viên hướng dẫn yêu cầu nguyên mẫu trong đợt nộp này.
- Phần cloud và báo cáo hoàn thành sớm, còn ít nhất 5 ngày công trước hạn nộp.
