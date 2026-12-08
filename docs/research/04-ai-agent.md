# YC4 — Tích hợp AI agent: nghiên cứu và đánh giá khả thi

> **Phạm vi trong đồ án chuyên ngành:** YC4 dừng ở **mức nghiên cứu**: so sánh phương án, chọn phương án, thiết kế và phương pháp đánh giá. Nhóm không triển khai nguyên mẫu trong giai đoạn này để dồn thời gian cho phần cloud streaming; nguyên mẫu chuyển sang luận văn tốt nghiệp ([ADR-0007](../adr/0007-ai-agent-research-only.md)).
>
> **Kết luận nghiên cứu:** tích hợp AI agent **khả thi ở mức nguyên mẫu tối thiểu** với codebase hiện tại, nếu agent chỉ **đọc** kết quả phân tích đã có (Gold + dữ liệu tham chiếu) qua một tập **tool có tham số, giới hạn theo tenant**. Agent không nằm trên đường găng của pipeline cloud streaming và không là đối tượng của các thí nghiệm cloud. Ước lượng **5–7 ngày công** cho một thành viên, làm song song với phần cloud. Các hướng agent can thiệp vào pipeline hoặc tự động ra quyết định **không khả thi** trong Phase 1.

## 1. Diễn giải yêu cầu

Đề tài yêu cầu “*nghiên cứu giải pháp tích hợp AI agent trong giải pháp*”. Nhóm diễn giải ở hai mức:

1. **Nghiên cứu (bắt buộc):** khảo sát các cách tích hợp agent vào một nền tảng dữ liệu dòng, đánh giá phương án theo rủi ro, chi phí, độ tin cậy, và chọn phương án phù hợp.
2. **Nguyên mẫu (giai đoạn sau):** chứng minh phương án được chọn hoạt động trên dữ liệu thật của pipeline, có bộ đánh giá, và tôn trọng cách ly tenant. Trong đồ án chuyên ngành, mức này chỉ được đặc tả (mục 4), chưa triển khai.

Agent **không** thay thế phần phân tích trong pipeline (S2/B1). Pipeline tạo ra số liệu đáng tin cậy; agent giúp người quản lý **hỏi** số liệu đó bằng ngôn ngữ tự nhiên.

## 2. Các phương án tích hợp

| Phương án | Mô tả | Ưu | Nhược / rủi ro | Đánh giá |
|---|---|---|---|---|
| A. Chatbot RAG trên tài liệu | LLM trả lời dựa trên tài liệu quy trình, giống mè | Dễ làm | Không dùng dữ liệu cảm biến; không liên quan pipeline | Chỉ là phần phụ |
| B. Text-to-SQL | LLM sinh SQL truy vấn Gold | Linh hoạt | SQL sai hoặc truy cập dữ liệu ngoài quyền; khó kiểm soát tenant; cần đánh giá câu SQL | Không chọn |
| **C. Tool-calling agent** | LLM chọn và gọi các hàm định nghĩa sẵn (có tham số, đã giới hạn theo tenant), rồi tổng hợp câu trả lời | Kiểm soát được dữ liệu agent thấy; tenant cố định ở tầng tool; dễ kiểm thử từng tool | Chỉ trả lời được các câu nằm trong phạm vi tool | **Chọn** |
| D. Agent trong pipeline | Agent đọc luồng và phát hiện bất thường hoặc gợi ý hành động | Gần ý tưởng “agentic” | Độ trễ và chi phí LLM trên mỗi sự kiện; kết quả không xác định, khó kiểm chứng; rủi ro khi tự động hành động | Không khả thi Phase 1 |
| E. Agent hành động (điều khiển tưới) | Agent gửi lệnh tới thiết bị | — | Rủi ro an toàn; không có thiết bị thật | Ngoài phạm vi |

Phương án C có thể kết hợp một tool tra cứu quy trình (phần A) để trả lời câu hỏi có ngữ cảnh nông học.

## 3. Đánh giá khả thi với codebase hiện tại

| Thành phần agent cần | Codebase hiện có | Khoảng cách | Mức độ |
|---|---|---|---|
| Số liệu tổng hợp theo ô/giờ | Gold hourly từ B1: độ ẩm, nhiệt độ, EC, mưa, completeness | Đủ cho câu hỏi lịch sử | ✅ Có |
| Truy vấn theo tenant | [`query_gold.py`](../../services/spark-jobs/query_gold.py) lọc `tenant_id` bắt buộc | Mỗi lần gọi tạo một SparkSession, quá chậm cho agent; cần lớp đọc nhẹ | 🟡 Cần lớp đọc mới |
| Lớp đọc nhẹ | Chưa có | Dùng DuckDB đọc Gold (Parquet hiện tại; Delta qua extension `delta` sau M2) | 🟡 1 ngày công |
| Giai đoạn sinh trưởng, cảnh báo | `varieties.json`, `blocks.json` có dữ liệu; **chưa có code** | Phụ thuộc P0-13 (phân tích cây mè) | 🟡 Phụ thuộc |
| Quy trình canh tác | `protocol.json` | Đủ cho tool tra cứu | ✅ Có |
| Registry tenant → farm → block | `farms.json`, `blocks.json`, `TENANT_BY_FARM` trong `common.py` | Đủ cho kiểm tra quyền | ✅ Có |
| Mô hình ngôn ngữ (LLM) | Chưa có | Cần một nhà cung cấp có tool-calling và API key; chi phí token nhỏ | 🟡 Quyết định của nhóm |
| Bộ đánh giá | Chưa có | Cần 20–30 câu hỏi có đáp án lấy từ fixture seed 42 | 🟡 1 ngày công |
| Thư mục service | [`services/agent/`](../../services/agent/README.md) chỉ có README | Toàn bộ code | 🔴 Chưa có |

**Kết luận khả thi:** phần lớn dữ liệu agent cần đã có hoặc sẽ có từ P0-13. Phần việc mới là **lớp tool** và **vòng lặp agent**, cả hai đều nhỏ và độc lập với hạ tầng cloud. Rủi ro chính không nằm ở kỹ thuật mà ở **phạm vi**: nếu mở rộng sang chatbot web, ghi nhớ hội thoại, đa ngôn ngữ, agent sẽ lấn thời gian của phần cloud.

## 4. Thiết kế tối thiểu được đề xuất

```text
Người dùng (CLI / notebook)
   │  câu hỏi + tenant đã xác định trước (không do LLM chọn)
   ▼
Vòng lặp agent  ──►  LLM (tool-calling)
   │                    │ chọn tool + tham số
   ▼                    ▼
Lớp tool (Python, tenant cố định khi khởi tạo)
   ├── list_blocks()                      → farms.json, blocks.json
   ├── get_block_status(block_id)         → Gold: giờ mới nhất + giai đoạn sinh trưởng
   ├── get_hourly_history(block_id, from, to, metric)
   ├── get_alerts(block_id?, from?, to?)  → output cảnh báo của P0-13
   └── lookup_protocol(stage | activity)  → protocol.json, varieties.json
   ▼
DuckDB đọc Gold Delta (local hoặc S3, extension delta)
```

**Quy tắc an toàn:**

- `tenant_id` được gán khi khởi tạo lớp tool; LLM **không có tham số tenant**. Tool kiểm tra `block_id` thuộc tenant, nếu không trả `forbidden`.
- Không có tool chạy SQL tự do; agent không có credential S3.
- Câu trả lời phải dẫn số liệu từ tool kèm `as_of`; thiếu dữ liệu thì trả `no_data`, không suy đoán.
- Agent chỉ đọc; không gửi lệnh, không ghi dữ liệu.

**Cách đánh giá (E9 trong scope):**

- **Tool tests (không cần LLM):** mỗi tool trả đúng giá trị so với fixture; gọi `block_id` của tenant khác trả `forbidden`.
- **Bộ câu hỏi chuẩn:** 20–30 câu tiếng Việt chia theo nhóm (trạng thái hiện tại, lịch sử, cảnh báo, quy trình, câu hỏi ngoài quyền, câu hỏi không có dữ liệu). Đo tỉ lệ chọn đúng tool, tỉ lệ đáp án đúng số liệu, và **tỉ lệ rò rỉ dữ liệu chéo tenant (phải bằng 0)**.

## 5. Phạm vi đề xuất

| Mức | Nội dung | Ước lượng |
|---|---|---|
| **Đồ án chuyên ngành (P0-14)** | Tài liệu này: so sánh phương án, lựa chọn, thiết kế lớp tool và quy tắc cách ly tenant, phương pháp đánh giá E9, rủi ro và giới hạn | Đã có; hoàn thiện khi viết báo cáo |
| Luận văn tốt nghiệp | Nguyên mẫu: lớp tool đọc Gold/tham chiếu qua DuckDB có kiểm tra tenant; tool tests; vòng lặp agent CLI với một LLM có tool-calling; bộ câu hỏi và kết quả E9; đọc Gold trên S3 | 5–7 ngày công |
| Phase 2 | Agent phát hiện bất thường trên luồng; gợi ý hành động có người duyệt; dùng dịch vụ LLM trên cloud (ví dụ Amazon Bedrock) | — |

**Phụ thuộc:** tool `get_block_status` và `get_alerts` cần P0-13 (giai đoạn sinh trưởng + cảnh báo trong Gold). Trước khi có, có thể phát triển trên fixture giả lập cùng schema.

**Không làm trong Phase 1:** giao diện chat web, lưu lịch sử hội thoại, xác thực người dùng, fine-tuning mô hình, agent tự động hành động.
