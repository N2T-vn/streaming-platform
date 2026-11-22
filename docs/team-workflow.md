# Quy trình làm việc nhóm

> Áp dụng cho cả ba vai trò. Quy ước kỹ thuật cho từng service: [CONTRIBUTING.md](../CONTRIBUTING.md).

## 1. Sở hữu thành phần

| Thành phần | Chủ sở hữu | Review bắt buộc |
| --- | --- | --- |
| `infra/` (Compose, Terraform, Spark image), `.github/` | Cloud/DevOps | FullStack hoặc AI |
| `services/spark-jobs/` – khung job, Bronze, ghi PostgreSQL | Cloud/DevOps | AI |
| `services/spark-jobs/` – logic Silver/Gold, quy tắc cảnh báo | AI | Cloud/DevOps |
| Generator, `data/reference/`, `data/scenarios/` | AI | Cloud/DevOps |
| `services/replayer/` | FullStack | Cloud/DevOps |
| `services/backend/`, `services/dashboard/` | FullStack | Cloud/DevOps (dữ liệu, bảo mật), AI (chatbot) |
| `services/agent/` | AI | FullStack |
| `schemas/`, `docs/schema.md`, `docs/topics.md` | Cloud/DevOps + AI | **Cả nhóm** |
| `docs/api-contracts.md`, `docs/api/` | FullStack | Cloud/DevOps, AI |
| `docs/ai-query-contract.md` | AI | FullStack |
| `docs/multi-tenancy.md` | Cloud/DevOps | **Cả nhóm** |
| `tests/` | Người viết code tương ứng | Theo thành phần |

## 2. Hợp đồng dùng chung

Các file sau là hợp đồng giữa các vai trò; thay đổi theo mục 6:

| Hợp đồng | Giữa |
| --- | --- |
| `schemas/*.schema.json`, [topics.md](topics.md) | Replayer ↔ Spark ↔ Backend |
| [schema.md](schema.md) mục 9 (định danh) | Mọi vai trò |
| Bảng Delta Silver/Gold ([architecture.md](architecture.md#52-bảng-và-phân-vùng)) | Spark ↔ Backend ↔ AI |
| Bảng PostgreSQL ([data-flow.md](data-flow.md#5-spark--trạng-thái-phục-vụ)) | Spark ↔ Backend |
| [api-contracts.md](api-contracts.md) | Backend ↔ Dashboard ↔ AI |
| [ai-query-contract.md](ai-query-contract.md) | Backend ↔ AI service |

## 3. Nhánh và pull request

| Quy ước | Nội dung |
| --- | --- |
| Nhánh chính | `main`, được bảo vệ ([ci-cd.md](ci-cd.md#branch-protection-cho-main)) |
| Tên nhánh | `<vai-trò>/<mô-tả-ngắn>`: `devops/terraform-s3`, `fullstack/auth-login`, `ai/silver-cleaning`, `docs/api-contracts` |
| Kích thước PR | Ưu tiên dưới ~400 dòng thay đổi; tách PR lớn |
| Mô tả PR | Theo [PULL_REQUEST_TEMPLATE](../.github/PULL_REQUEST_TEMPLATE.md) |
| Merge | Squash merge sau khi CI xanh và đủ review |
| Commit | Tiền tố `feat:`, `fix:`, `docs:`, `chore:`, `test:` |

## 4. Trách nhiệm review

| Người review | Kiểm tra |
| --- | --- |
| Mọi người | Đúng hợp đồng; có test hoặc giải thích vì sao chưa có; tài liệu cập nhật; không có secret |
| Cloud/DevOps | Cấu hình qua biến môi trường; Dockerfile và health check; tác động chi phí AWS; tách dữ liệu khách hàng |
| FullStack | Tác động tới API, dashboard; xác thực và phân quyền |
| AI | Tác động tới logic dữ liệu, chất lượng cảnh báo, công cụ chatbot |

Thời gian phản hồi review mục tiêu: trong 1 ngày làm việc.

## 5. Bàn giao giao diện

Mỗi lần bàn giao một giao diện (interface handover) gồm:

1. Hợp đồng đã merge (schema, API, bảng).
2. Dữ liệu mẫu hoặc mock bên nhận dùng được ngay.
3. Lệnh chạy thử (`make ...`) và kết quả mong đợi.
4. Ghi chú giới hạn đã biết.

| Bàn giao | Từ → Đến | Nội dung |
| --- | --- | --- |
| H1 | AI → FullStack, Cloud/DevOps | Dataset 1 ngày + `scenarios.json` |
| H2 | Cloud/DevOps → AI | Spark image + job Bronze chạy được, đọc/ghi S3 |
| H3 | Cloud/DevOps → FullStack | PostgreSQL schema + seed khách hàng demo; Gold có dữ liệu mẫu |
| H4 | AI → FullStack | Bảng Gold đầy đủ + quy tắc cảnh báo |
| H5 | FullStack → AI | Endpoint thực thi công cụ chatbot |

## 6. Thay đổi ảnh hưởng nhiều vai trò

1. Mở issue mô tả thay đổi, lý do, thành phần bị ảnh hưởng.
2. Gắn chủ sở hữu của mọi thành phần bị ảnh hưởng; thống nhất trong cuộc họp tuần hoặc trong issue.
3. Một PR cập nhật hợp đồng (schema/tài liệu) **trước**, được review bởi mọi bên bị ảnh hưởng.
4. Các PR hiện thực theo sau; thay đổi không tương thích dùng phiên bản mới song song ([schema.md](schema.md#10-thời-gian-kiểm-tra-hợp-lệ-và-tiến-hóa-schema)).
5. Quyết định kiến trúc mới hoặc đảo ngược quyết định cũ → viết ADR ([adr/README.md](adr/README.md)).

## 7. Mốc tích hợp

| Mốc | Điều kiện |
| --- | --- |
| I1 | Replayer gửi dataset 1 ngày vào Kafka; Spark ghi Bronze lên S3 |
| I2 | Silver có `tenant_id`; Gold có `block_metrics`; PostgreSQL có trạng thái mới nhất |
| I3 | Dashboard hiển thị dữ liệu thật của 2 khách hàng, tách đúng; cảnh báo chạy |
| I4 | Chatbot trả lời L1–L2 bằng công cụ thật; kiểm thử tách dữ liệu đạt |
| I5 | Đối soát cả vụ, đo hiệu năng và phục hồi; (tùy chọn) demo EC2 |

Lịch cụ thể theo tài liệu phân công của nhóm.

## 8. Definition of Done

Một hạng mục được coi là xong khi:

- [ ] Code đã merge vào `main`, CI xanh.
- [ ] Có test tự động, hoặc có lý do ghi trong PR vì sao chưa thể.
- [ ] Hợp đồng và tài liệu liên quan đã cập nhật; trạng thái trong README gốc đã cập nhật.
- [ ] Không có secret trong repo; cấu hình mới có trong `.env.example`.
- [ ] Đã được người dùng của giao diện đó (bên nhận bàn giao) chạy thử.
