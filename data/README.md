# Dữ liệu

Dataset được **mô phỏng** theo schema trong [docs/schema.md](../docs/schema.md). File dataset đầy đủ không commit lên Git.

| Thư mục | Nội dung | Commit |
| --- | --- | --- |
| `reference/` | Dữ liệu tham chiếu: giống, nông trại, ô trồng, quy trình, vụ | Có |
| `sample/` | Vài bản ghi mẫu cho mỗi topic, có cả lỗi cố ý (null, giá trị vô lý, trùng) | Có |
| `generated/` | Dataset đầy đủ do bộ sinh dữ liệu tạo ra | Không |

Kiểm tra dữ liệu mẫu khớp schema: `make validate-schemas`.
