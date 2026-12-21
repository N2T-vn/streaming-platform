# Dữ liệu

Dataset được **mô phỏng** theo contract trong [docs/data-contract.md](../docs/data-contract.md) và JSON Schema trong [schemas/](../schemas/). File dataset đầy đủ không commit lên Git.

| Thư mục | Nội dung | Commit |
| --- | --- | --- |
| `reference/` | Dữ liệu tham chiếu: giống, nông trại, ô trồng, quy trình, vụ | Có |
| `sample/` | Vài bản ghi mẫu cho mỗi topic, có cả lỗi cố ý (null, giá trị vô lý, trùng) | Có |
| `generated/` | Dataset đầy đủ do bộ sinh dữ liệu tạo ra | Không |
| `lakehouse-local*/` | Lakehouse Delta khi chạy pipeline local (Bronze, Silver, Gold, checkpoint) | Không |

Kiểm tra dữ liệu mẫu khớp schema: `make validate-schemas`.
