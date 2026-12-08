# AgriStream — Multi-Tenant Smart Farm Monitoring Platform

Đồ án chuyên ngành: **Nghiên cứu và phát triển giải pháp truyền dẫn, lưu trữ và phân tích dữ liệu cho vùng trồng nông nghiệp trên nền tảng điện toán đám mây**, áp dụng cho vùng trồng mè với dữ liệu IoT mô phỏng từ nhiều trang trại. Trọng tâm là **cloud data streaming**; website không thuộc phạm vi nghiệm thu.

## Kiến trúc mục tiêu

```text
Generator (gateway theo farm) ─MQTT─► AWS IoT Core ─► Amazon MSK ─► Spark trên EC2
    S1 Streaming → Bronze → S2 Streaming → Silver → B1 Batch → Gold   (Delta Lake trên Amazon S3)
    Gold → query CLI (tenant-scoped); Bronze/Silver/Gold → streaming dashboard (nội bộ)
```

Chế độ local (Kafka Docker + Spark Docker) dùng cho phát triển, CI và baseline thí nghiệm. Chi tiết: [docs/architecture.md](docs/architecture.md); phạm vi và tiêu chí nghiệm thu: [docs/scope.md](docs/scope.md).

## Thành phần hiện có

| Thành phần | Trạng thái |
|---|---|
| Kafka KRaft, topic init, Kafka UI (local) | Implemented |
| Generator/Replayer (ghi Kafka) | Implemented; chế độ MQTT chưa có |
| Spark S1/S2/B1, query Gold theo tenant | Implemented, Delta Lake local hoặc S3 (`--storage-root s3`); chưa chạy acceptance trên S3 |
| JSON Schemas và reference data | Implemented |
| Phân tích cây mè: `crop_stage`, cảnh báo, kịch bản ground truth (P0-13) | Implemented (Gold Delta); có regression test |
| AI agent (P0-14) | Chỉ nghiên cứu, không triển khai nguyên mẫu — [docs/research/04-ai-agent.md](docs/research/04-ai-agent.md), [ADR-0007](docs/adr/0007-ai-agent-research-only.md) |
| AWS: IoT Core, MSK, EC2 | Planned — pilot thủ công trên Console, sau đó Terraform |
| Streaming dashboard (`services/stream-dashboard`): chọn Farm 1 / Farm 2, hiển thị bằng số liệu, đọc Bronze/Silver/Gold Delta, tự làm mới | Implemented — [hướng dẫn](services/stream-dashboard/README.md) |
| `services/backend`, `services/dashboard` | Demo cũ, chỉ để tham khảo ([ADR-0006](docs/adr/0006-reduce-application-layer.md)) |

## Bắt đầu nhanh

```powershell
Copy-Item .env.example .env
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
```

Generator host:

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/replayer/requirements.txt
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 --ticks 2 `
  --event-interval-seconds 900 --send-interval-seconds 3 --speed 1 --seed 42
```

Hướng dẫn đầy đủ, gồm S1/S2/B1, Kafka consumer, smoke test cho collaborator, inspect output và troubleshooting: [docs/development-guide.md](docs/development-guide.md).

## Tài liệu chính

- [scope.md](docs/scope.md): phạm vi Phase 1, P0/P1, thí nghiệm E1–E8 (E9 chỉ thiết kế) và DoD.
- [research/](docs/research/README.md): phần nghiên cứu theo đề cương — loại dữ liệu vùng trồng (YC1), so sánh kiến trúc dữ liệu lớn (YC2), nghiên cứu tích hợp AI agent (YC4).
- [architecture.md](docs/architecture.md): kiến trúc cloud streaming, cách ly tenant, storage và recovery.
- [data-contract.md](docs/data-contract.md): MQTT, Kafka topics, schemas, time semantics, Bronze/Silver/Gold và phân tích cây mè.
- [interfaces.md](docs/interfaces.md): interface dữ liệu, query CLI và thiết kế agent tools.
- [development-guide.md](docs/development-guide.md): setup, commands, CI/workflow và troubleshooting.
- [testing.md](docs/testing.md): correctness, reconciliation, recovery và cloud evaluation.
- [adr/](docs/adr/README.md): các quyết định kiến trúc.
- [future-improvements.md](docs/future-improvements.md): hướng Phase 2.

Machine-readable contracts vẫn được giữ tại [schemas/](schemas/) và [docs/api/openapi.yaml](docs/api/openapi.yaml). Reference materials được giữ nguyên trong [docs/refer/](docs/refer/). ADR history được giữ trong [docs/adr/](docs/adr/).

## Địa chỉ local

| Thành phần | Địa chỉ |
|---|---|
| Kafka từ host | `127.0.0.1:9092` |
| Kafka từ container | `kafka:29092` |
| Kafka UI | `http://localhost:8081` |
| Streaming dashboard | `http://localhost:8501` |
| Dashboard demo cũ | `http://127.0.0.1:8000/` |

Không commit `.env`, credentials, generated data, checkpoints hoặc local volumes. Không deploy AWS resources từ bước local quick start.
