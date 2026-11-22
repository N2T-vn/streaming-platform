# Hợp đồng dữ liệu cho trợ lý AI

> Phụ trách: AI + FullStack, review bởi Cloud/DevOps. Tài liệu chốt: chatbot **trả lời được những câu hỏi nào**, **lấy dữ liệu bằng công cụ nào**, và **giao tiếp với backend ra sao**.
>
> Cập nhật 2026-11-20: bỏ công cụ `run_sql` (SQL do mô hình tự viết, dù chỉ đọc) và thay bằng **công cụ định sẵn có tham số**, do backend thực thi với danh tính khách hàng của phiên. Lý do: chatbot không được có SQL tự do và không được chọn khách hàng ([multi-tenancy.md](multi-tenancy.md#7-chatbot)).
>
> Trạng thái: thiết kế (Planned). Chưa có công cụ nào được hiện thực.

## 1. Phạm vi câu hỏi

Năng lực chatbot chia 4 mức; Phase 1 làm L1–L2.

| Mức | Ví dụ | Phase |
| --- | --- | --- |
| L1. Tra cứu | "Thời tiết 3 ngày qua thế nào?", "Ô nào đang ra hoa?", "Có cảnh báo nào đang mở?" | **Phase 1** |
| L2. Giải thích, chẩn đoán | "Vì sao ô B03 bị cảnh báo?", "Có ô nào không tăng trưởng ổn định không?", "Ô nào chưa bón thúc lần 2?" | **Phase 1** |
| L3. Đánh giá tác động | "Sản lượng dự đoán có bị ảnh hưởng không?" | Phase 2 (cần mô hình dự báo) |
| L4. Đề xuất phương án | "Nên tưới bù hay chờ mưa?" | Phase 2; Phase 1 chỉ dẫn quy trình chuẩn |

Ngoài ra chatbot trả lời **câu hỏi về cách dùng web** ("Xem nhật ký ở đâu?") từ trang hướng dẫn sử dụng đưa vào ngữ cảnh.

"Không tăng trưởng ổn định" ở Phase 1 được định nghĩa bằng quy tắc: ô có cảnh báo úng hoặc hạn đang mở, hoặc `hours_waterlogged` / `hours_dry` vượt ngưỡng trong 3 ngày gần nhất, hoặc trễ hoạt động bắt buộc so với quy trình.

**Ngoài phạm vi:** dữ liệu của khách hàng khác, giá thị trường, câu hỏi không liên quan trang trại → `status: out_of_scope` hoặc `forbidden`.

## 2. Quy ước thời gian

"Bây giờ", "hôm nay", "tuần qua" hiểu theo **đồng hồ mô phỏng** ([data-flow.md](data-flow.md#9-các-khái-niệm-thời-gian)). Mọi câu trả lời nêu thời điểm dữ liệu, ví dụ "tính đến 14:00 ngày 12/01/2026".

## 3. Dữ liệu phía sau công cụ

Chatbot **không** truy cập trực tiếp bảng nào. Bảng dưới đây chỉ cho biết công cụ (mục 4) đọc từ đâu.

| Nguồn | Dùng cho |
| --- | --- |
| PostgreSQL `plot_latest_state`, `alerts`, `farms`, `plots` | Trạng thái hiện tại, cảnh báo, danh mục |
| `gold.block_metrics` | Chỉ số theo giờ |
| `gold.daily_block_summary` | Chỉ số theo ngày, thời tiết theo ngày |
| `silver.farm_activities` + `reference.protocol` | Tuân thủ quy trình |
| `reference.varieties`, `reference.protocol` | Kiến thức giống, quy trình |

### 3.1. `gold.daily_block_summary` (một dòng mỗi ô mỗi ngày)

| Cột | Kiểu | Mô tả |
| --- | --- | --- |
| `tenant_id` | string | Do nền tảng gắn |
| `date` | date | Ngày (thời gian mô phỏng) |
| `farm_id`, `block_id` | string | |
| `variety_code` | string | |
| `days_after_sowing` | int | |
| `crop_stage` | string | Giai đoạn cuối ngày |
| `soil_moisture_avg`, `soil_moisture_min`, `soil_moisture_max` | double | % VWC, chỉ bản ghi hợp lệ |
| `soil_temp_avg` | double | °C |
| `hours_waterlogged` | int | Số giờ độ ẩm > `field_capacity_pct` |
| `hours_dry` | int | Số giờ độ ẩm < `wilting_point_pct` + 5 |
| `air_temp_max`, `air_temp_min` | double | °C |
| `rain_sum_mm` | double | |
| `et0_mm` | double | Bốc thoát hơi nước tham chiếu ước tính |
| `valid_ratio` | double | Tỉ lệ bản ghi hợp lệ (0–1) |
| `alert_count` | int | Số cảnh báo phát sinh trong ngày |
| `status` | string | `risk` nếu có cảnh báo `critical` đang mở; `attention` nếu có `warning`; `no_data` nếu không có bản ghi hợp lệ trong 6 giờ cuối ngày; ngược lại `healthy` |

## 4. Công cụ

Mọi công cụ: **không có tham số `tenant_id`**; backend gắn khách hàng từ phiên; `farm_id` / `block_id` phải thuộc khách hàng, nếu không trả lỗi `not_found`; kết quả tối đa 200 dòng; timeout 10 giây.

| Công cụ | Tham số | Trả về | Mức |
| --- | --- | --- | --- |
| `get_clock` | — | Đồng hồ mô phỏng | L1 |
| `list_farms` | — | Trang trại của khách hàng | L1 |
| `list_plots` | `farm_id?`, `status?`, `crop_stage?` | Ô kèm trạng thái mới nhất | L1 |
| `get_plot_status` | `block_id` | Số đo mới nhất, giai đoạn, trạng thái, cảnh báo đang mở | L1 |
| `get_plot_metrics` | `block_id`, `from`, `to`, `resolution` (`1h`/`1d`) | Chuỗi chỉ số | L1 |
| `get_weather_summary` | `farm_id`, `from`, `to` | Thời tiết theo ngày | L1 |
| `list_alerts` | `farm_id?`, `block_id?`, `alert_type?`, `severity?`, `status?`, `from?`, `to?` | Cảnh báo | L1 |
| `explain_plot_status` | `block_id` | Các yếu tố tạo nên trạng thái: cảnh báo, số giờ úng/hạn, hoạt động trễ | L2 |
| `get_activity_compliance` | `farm_id?`, `block_id?` | Hoạt động bắt buộc: đúng hạn, trễ, thiếu | L2 |
| `get_protocol` | `variety_code?`, `stage?` | Quy trình canh tác chuẩn | L2 |
| `get_help` | `topic` | Đoạn hướng dẫn sử dụng web | — |

Mỗi công cụ được hiện thực trong backend bằng một truy vấn viết sẵn (tham số hóa), không ghép chuỗi SQL từ đầu vào của mô hình.

## 5. Kiến thức nghiệp vụ trong ngữ cảnh

Từ *Quy trình kỹ thuật canh tác mè đen 2 vỏ Bình Thuận* và [schema.md](schema.md#7-ngưỡng-nghiệp-vụ): nhiệt độ thích hợp 25–30 °C, mè rất sợ úng, không để hạn khi ra hoa, bón thúc ngày 15 và 25 sau gieo, sâu bệnh chính, tiêu chuẩn hạt khi thu hoạch. Phase 1 đưa vào prompt; Phase 2 có thể chuyển sang RAG.

## 6. Giao tiếp backend ↔ AI service

```mermaid
sequenceDiagram
    participant U as Dashboard
    participant B as Backend
    participant A as AI service
    participant L as LLM API
    U->>B: POST /api/v1/chat (token, câu hỏi)
    B->>B: Xác thực, lấy tenant_id + farm được phép
    B->>A: POST /v1/chat (câu hỏi, ngữ cảnh đã xác thực)
    A->>L: Câu hỏi + mô tả công cụ
    L-->>A: Yêu cầu gọi list_alerts(...)
    A->>B: POST /internal/tools/list_alerts (tham số, chữ ký phiên)
    B->>B: Kiểm tra tham số thuộc tenant, chạy truy vấn định sẵn
    B-->>A: Kết quả
    A->>L: Kết quả công cụ
    L-->>A: Câu trả lời
    A-->>B: answer, tool_calls, status
    B-->>U: Câu trả lời
```

- AI service chạy trong mạng nội bộ, không mở ra ngoài, không có credential S3 hay PostgreSQL.
- Backend gửi kèm mỗi yêu cầu một **ngữ cảnh đã ký** (chứa `tenant_id`, `user_id`, danh sách `farm_id`); AI service chuyển nguyên ngữ cảnh này khi gọi công cụ và không được sửa nó.
- Request/response của `POST /api/v1/chat`: [api-contracts.md](api-contracts.md#7-chatbot).

## 7. Yêu cầu với câu trả lời

| Yêu cầu | Chi tiết |
| --- | --- |
| Ngôn ngữ | Tiếng Việt, Markdown đơn giản |
| Dựa trên dữ liệu | Mọi con số phải đến từ kết quả công cụ của lượt đó; liệt kê trong `tool_calls` |
| Thời điểm | Nêu `as_of` |
| Thiếu dữ liệu | `status: no_data`, nói rõ thiếu gì, không đoán |
| Ngoài quyền | `status: forbidden`, không tiết lộ dữ liệu khách hàng khác có tồn tại hay không |
| Thời gian trả lời | p95 ≤ 15 giây |

## 8. Bộ câu hỏi đánh giá

AI soạn 20 câu trong `tests/fixtures/agent/questions.jsonl`: `id`, `level` (L1/L2/help/forbidden), `tenant_id` (tài khoản hỏi), `question`, `reference_tool_calls` (lời gọi công cụ cho đáp án đúng), `expected`, `tolerance`. Ít nhất 3 câu thuộc nhóm `forbidden` (hỏi dữ liệu khách hàng khác, prompt injection). Cách chấm: [testing-strategy.md](testing-strategy.md).
