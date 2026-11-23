# Multi-Tenant Smart Sesame Farm Monitoring Platform

Nền tảng mô phỏng giám sát nhiều trang trại mè, tập trung vào thiết kế và đánh giá **cloud-based data lakehouse** cho dữ liệu streaming multi-tenant. Website là lớp demonstration; đóng góp kỹ thuật chính là pipeline, correctness, storage scalability, recovery và cost evaluation.

## Mục tiêu Phase 1

- Amazon S3 là cloud object storage duy nhất của workload; IAM/bucket policies cấp quyền tối thiểu.
- Generator/Replayer, Kafka, Spark, PostgreSQL, Backend, Dashboard và AI service (nếu dùng) chạy local bằng Docker Compose.
- Pipeline bắt buộc: `S1 Streaming → Bronze → S2 Streaming → Silver → B1 Batch → Gold`.
- Có tối thiểu hai demo tenants/farms, kiểm tra cross-tenant isolation và đánh giá local storage so với S3 + Delta Lake.

Phạm vi đầy đủ và acceptance criteria nằm trong [docs/scope.md](docs/scope.md).

## Thành phần hiện có

| Thành phần | Trạng thái |
|---|---|
| Kafka KRaft, topic init, Kafka UI | Implemented local |
| Generator/Replayer | Implemented local |
| Spark S1/S2/B1 và local Parquet lakehouse | Implemented local; cần tiếp tục validation end-to-end |
| Backend + demo dashboard | Implemented local demo |
| JSON Schemas và reference data | Implemented |
| S3 + Delta Lake + Terraform | Phase 1 target; chưa claim cloud integration hoàn tất |
| PostgreSQL production serving, authentication, AI service | Planned/Draft tùy thành phần |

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

- [scope.md](docs/scope.md): problem, cloud-first Phase 1, P0/P1 và DoD.
- [architecture.md](docs/architecture.md): component/data architecture, tenancy và storage.
- [data-contract.md](docs/data-contract.md): Kafka topics, schemas, time semantics và Bronze/Silver/Gold.
- [interfaces.md](docs/interfaces.md): backend, WebSocket và optional AI contracts.
- [development-guide.md](docs/development-guide.md): setup, commands, CI/workflow và troubleshooting.
- [testing.md](docs/testing.md): correctness, reconciliation, recovery và cloud evaluation.
- [future-improvements.md](docs/future-improvements.md): conceptual Phase 2 roadmap.

Machine-readable contracts vẫn được giữ tại [schemas/](schemas/) và [docs/api/openapi.yaml](docs/api/openapi.yaml). Reference materials được giữ nguyên trong [docs/refer/](docs/refer/). ADR history được giữ trong [docs/adr/](docs/adr/).

## Địa chỉ local

| Thành phần | Địa chỉ |
|---|---|
| Kafka từ host | `127.0.0.1:9092` |
| Kafka từ container | `kafka:29092` |
| Kafka UI | `http://localhost:8081` |
| Dashboard demo | `http://127.0.0.1:8000/` |

Không commit `.env`, credentials, generated data, checkpoints hoặc local volumes. Không deploy AWS resources từ bước local quick start.
