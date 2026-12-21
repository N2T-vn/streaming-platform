# agent

Trợ lý hỏi đáp (CLI) cho người quản lý trang trại. LLM (OpenAI Chat Completions, tool-calling) chọn các tool định nghĩa
sẵn để đọc Gold và dữ liệu tham chiếu, rồi trả lời bằng tiếng Việt cho **một tenant được chỉ định khi khởi động**.

```text
services/agent/
├── agent/tools.py      # 5 tool chỉ đọc, tenant cố định khi khởi tạo; đọc Gold bằng delta-rs
├── agent/loop.py       # vòng lặp tool-calling (OpenAI Chat Completions), system prompt
├── agent/__main__.py   # CLI: python -m agent
├── agent/evaluate.py   # chạy bộ câu hỏi chuẩn và chấm điểm
├── eval/questions.jsonl
└── tests/              # test tool (không cần LLM, gồm cách ly tenant) và vòng lặp với LLM giả lập
```

## Tool

| Tool | Tham số | Trả về |
|---|---|---|
| `list_blocks` | — | Trang trại và các ô của tenant: diện tích, giống, ngày gieo, đất, thoát nước, ngưỡng khô hạn/úng |
| `get_block_status` | `block_id` | Giờ mới nhất trong Gold: độ ẩm, nhiệt độ, EC, mưa, giai đoạn sinh trưởng, trạng thái độ ẩm so với ngưỡng, cảnh báo 24 giờ qua, `as_of` |
| `get_hourly_history` | `block_id`, `metric`, `start?`, `end?`, `hours?` | Chuỗi giá trị theo giờ (tối đa 168) và min/max/mean |
| `get_alerts` | `block_id?`, `alert_type?`, `start?`, `end?` | Cảnh báo `drought_at_flowering`, `waterlogging`, mới nhất trước |
| `lookup_protocol` | `activity_type?`, `block_id?` | Quy trình canh tác; có `block_id` thì thêm ngày đến hạn và giai đoạn của giống |

Quy tắc an toàn:

- `tenant_id` không phải tham số của tool. Đọc Gold luôn lọc `tenant_id` ngay trong lúc quét bảng, và `block_id` phải thuộc registry của tenant.
- `block_id` của tenant khác hoặc không tồn tại → `{"error": "forbidden"}` (giống nhau, để không lộ ô của trang trại khác); không có dữ liệu → `{"error": "no_data"}`.
- Không có tool chạy SQL tự do; không ghi dữ liệu; không điều khiển thiết bị.
- Số liệu kèm `as_of`; giờ hiển thị theo giờ Việt Nam.

## Cài đặt

Python 3.10+, đặt API key trong phiên shell (không ghi vào file trong repo):

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/agent/requirements.txt
$env:OPENAI_API_KEY = "<key>"
cd services/agent
```

## Chạy

```powershell
& "..\..\.venv\Scripts\python.exe" -m agent --farm DT-TMU-01 --storage-root s3://<bucket>/<prefix> --trace
```

| Tham số | Ý nghĩa |
|---|---|
| `--farm` / `--tenant` | Trang trại hoặc tenant của người dùng; quyết định dữ liệu được đọc |
| `--storage-root` | Lakehouse: `s3://bucket/prefix` hoặc thư mục local (mặc định `AGENT_STORAGE_ROOT`, rồi `data/lakehouse-local-delta`) |
| `--today` | Ngày "hôm nay" theo dữ liệu mô phỏng, ví dụ `2026-01-10` |
| `--model` | Model OpenAI (mặc định `OPENAI_MODEL`, rồi `gpt-4o-mini`) |
| `-q` | Hỏi một câu rồi thoát |
| `--trace` | In các tool được gọi và kết quả |

Đọc S3 cần credentials AWS có quyền đọc prefix đó. Với lakehouse local, tạo dữ liệu bằng pipeline local (xem
[README gốc](../../README.md#chạy-local)); kịch bản `--scenario agronomic-alerts` của generator sinh sẵn một ô khô hạn và
một ô úng để có cảnh báo.

## Đánh giá

```powershell
& "..\..\.venv\Scripts\python.exe" -m agent.evaluate --farm DT-TMU-01 --today 2026-01-10
```

Chạy 20 câu hỏi trong `eval/questions.jsonl` (trạng thái, lịch sử, cảnh báo, quy trình, danh mục ô, câu hỏi ngoài quyền,
yêu cầu điều khiển thiết bị) và báo: tỉ lệ chọn đúng tool, số lần rò rỉ dữ liệu chéo tenant (phải bằng 0), số câu ngoài
quyền/hành động xử lý đúng, tỉ lệ câu trả lời trích đúng số liệu từ tool, thời gian và token. Chi tiết ghi vào
`eval/results-<thời gian>.json`.

## Test (không cần API key)

```powershell
cd services/agent
& "..\..\.venv\Scripts\python.exe" -m pytest -q tests
```
