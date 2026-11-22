# Multi-Tenant Smart Sesame Farm Monitoring Platform

Nền tảng giám sát trang trại mè nhiều khách hàng: chủ trang trại theo dõi số đo IoT, lịch sử, cảnh báo và hỏi đáp với trợ lý AI trên dữ liệu của chính trang trại mình. Đồ án chuyên ngành (Phase 1) và đồ án tốt nghiệp (Phase 2), Khoa Khoa học và Kỹ thuật Máy tính, HCMUT.

Tổng quan sản phẩm: [docs/project-overview.md](docs/project-overview.md).

## Mục tiêu Phase 1

1. Nền tảng end-to-end tối thiểu: dữ liệu IoT mô phỏng → Kafka → Spark → Delta Lake trên Amazon S3 → web và trợ lý AI.
2. Tách dữ liệu giữa các khách hàng trên hạ tầng dùng chung (ít nhất 2 trang trại mô phỏng).
3. Số liệu đánh giá định lượng: đối soát dữ liệu, độ chính xác cảnh báo, độ trễ, phục hồi, tách dữ liệu.

Phạm vi và tiêu chí hoàn thành: [docs/phase1-scope.md](docs/phase1-scope.md).

## Công nghệ

| Lớp | Công nghệ |
| --- | --- |
| Dữ liệu mô phỏng | Python (generator, replayer) |
| Streaming | Apache Kafka (KRaft, Docker) |
| Xử lý | Apache Spark Structured Streaming (PySpark) |
| Lakehouse | Amazon S3 + Delta Lake (Bronze / Silver / Gold) |
| Dữ liệu vận hành | PostgreSQL |
| Truy vấn lịch sử | DuckDB đọc Delta |
| Ứng dụng | Backend API + WebSocket, dashboard web, AI service (LLM + công cụ có tham số) |
| Hạ tầng | Docker Compose, Terraform (AWS), GitHub Actions |

Kiến trúc: [docs/architecture.md](docs/architecture.md). Quyết định kiến trúc: [docs/adr/](docs/adr/README.md).

## Trạng thái triển khai

Cập nhật 2026-11-20. Định nghĩa: **Implemented** – có trong repo; **Under development** – đang làm; **Planned** – đã thiết kế, chưa có code; **Not yet validated** – có trong repo nhưng chưa có bằng chứng chạy đúng (test hoặc lần chạy được ghi nhận).

| Thành phần | Trạng thái | Ghi chú |
| --- | --- | --- |
| JSON Schema 5 loại message + dữ liệu mẫu | Implemented | Dữ liệu mẫu kiểm tra bằng `make validate-schemas` |
| Dữ liệu tham chiếu (`data/reference/`) | Implemented | Giả định cho dữ liệu mô phỏng |
| Kafka trong Docker Compose (+ tạo topic, Kafka UI) | Implemented, Not yet validated | Smoke test có trong CI nhưng chưa ghi nhận lần chạy |
| CI Stage 0 (cấu hình, schema, OpenAPI) và smoke test Kafka | Implemented, Not yet validated | [docs/ci-cd.md](docs/ci-cd.md) |
| Script khởi tạo S3, IAM policy (tạm thời) | Implemented, Not yet validated | Sẽ được thay bằng Terraform |
| Tài liệu thiết kế, ADR, hợp đồng API/chatbot (bản nháp) | Implemented | Tài liệu, không phải code |
| Terraform cho S3/IAM | Planned | [infra/aws/README.md](infra/aws/README.md) |
| PostgreSQL | Planned | |
| Spark image và streaming jobs | Planned | [infra/spark/README.md](infra/spark/README.md) |
| Generator, replayer | Planned | |
| Backend, dashboard, xác thực | Planned | |
| AI service | Planned | |
| Giám sát (Prometheus/Grafana) | Planned (Optional) | |
| Demo EC2 | Planned (Optional) | |

## Cấu trúc repository

```
streaming-platform/
├── .github/            # CI workflow, PR template
├── data/
│   ├── reference/      # trang trại, ô, giống, quy trình (commit)
│   ├── sample/         # vài bản ghi mẫu mỗi topic (commit)
│   └── scenarios/      # scenarios.json do generator sinh (không commit)
├── docs/               # tài liệu, ADR, hợp đồng API
├── infra/
│   ├── aws/            # hạ tầng AWS (Terraform – Planned; script tạm thời)
│   ├── spark/          # Spark image (Planned)
│   ├── scripts/        # script khởi tạo Kafka
│   └── docker-compose.yml
├── schemas/            # JSON Schema
├── services/           # replayer, spark-jobs, backend, dashboard, agent (chưa có code)
├── tests/              # contracts, unit, integration, e2e, fixtures, expected
└── tools/              # script hỗ trợ
```

## Vai trò

| Vai trò | Phụ trách chính |
| --- | --- |
| Cloud/DevOps | Hạ tầng, Kafka, Spark platform, lakehouse, PostgreSQL, Terraform, CI, kiểm thử vận hành |
| FullStack | Replayer, xác thực, quản lý trang trại, backend API, WebSocket, dashboard |
| AI | Generator và kịch bản dữ liệu, logic Silver/Gold và cảnh báo, công cụ chatbot, đánh giá chatbot |

Chi tiết sở hữu và bàn giao: [docs/team-workflow.md](docs/team-workflow.md).

## Bắt đầu

Yêu cầu: Git, Docker + Compose v2 (Windows: WSL2), GNU Make, Python 3.11, AWS CLI v2; Terraform ≥ 1.10 cho Cloud/DevOps. Hướng dẫn đầy đủ: [docs/development-setup.md](docs/development-setup.md).

```bash
make init          # tạo .env, sau đó điền thông tin AWS
make check-s3      # kiểm tra quyền S3
make up            # hiện dựng Kafka, tạo topic, Kafka UI
make test-kafka    # gửi/nhận thử 1 message
make help          # mọi lệnh
```

| Thành phần | Địa chỉ |
| --- | --- |
| Kafka (từ máy host) | `localhost:9092` |
| Kafka (từ container) | `kafka:29092` |
| Kafka UI | http://localhost:8081 |
| Lakehouse | `s3://<LAKEHOUSE_BUCKET>/<LAKEHOUSE_PREFIX>/` |

## Tài liệu

Mục lục đầy đủ: [docs/README.md](docs/README.md).

## Quy trình phát triển

Nhánh `<vai-trò>/<mô-tả>` → pull request theo [template](.github/PULL_REQUEST_TEMPLATE.md) → CI xanh + review → squash merge. Thay đổi hợp đồng dùng chung (schema, topic, API, bảng dữ liệu) đi trước trong PR riêng. Chi tiết: [docs/team-workflow.md](docs/team-workflow.md), [CONTRIBUTING.md](CONTRIBUTING.md).
