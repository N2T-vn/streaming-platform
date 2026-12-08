# agent

**Phụ trách:** AI · **Hạng mục:** P0-14 trong [scope](../../docs/scope.md) · **Trạng thái:** Chỉ nghiên cứu — chưa triển khai trong đồ án chuyên ngành ([ADR-0007](../../docs/adr/0007-ai-agent-research-only.md)); cấu trúc dưới đây là kế hoạch cho giai đoạn luận văn

AI agent tối thiểu dạng CLI: LLM có tool-calling chọn các tool định nghĩa sẵn để đọc Gold và dữ liệu tham chiếu, trả lời câu hỏi của người quản lý trang trại cho **một tenant được chỉ định khi khởi động**.

- Nghiên cứu và đánh giá khả thi: [docs/research/04-ai-agent.md](../../docs/research/04-ai-agent.md)
- Danh sách tool và quy tắc: [docs/interfaces.md](../../docs/interfaces.md#3-agent-tools-thiết-kế-chưa-triển-khai)

## Cấu trúc dự kiến

```text
services/agent/
├── tools.py          # lớp tool, tenant cố định khi khởi tạo; đọc Gold bằng DuckDB
├── agent.py          # vòng lặp tool-calling với LLM, CLI
├── eval/questions.jsonl   # 20–30 câu hỏi chuẩn + đáp án từ fixture seed 42
└── tests/test_tools.py    # kiểm thử tool không cần LLM, gồm test cross-tenant
```

## Thứ tự làm

1. `tools.py` + `tests/test_tools.py` trên Gold local (không cần LLM).
2. `agent.py` với một nhà cung cấp LLM có tool-calling (quyết định số 9 trong scope).
3. Bộ câu hỏi và chạy đánh giá E9.
4. Sau P0-13: thêm `crop_stage` và cảnh báo vào `get_block_status`, `get_alerts`.
