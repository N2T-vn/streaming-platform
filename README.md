# AgriStream

Nền tảng cloud truyền dẫn, lưu trữ và phân tích dữ liệu dòng cho vùng trồng nông nghiệp, thí điểm trên vùng trồng mè
(Đồng Tháp) với dữ liệu IoT mô phỏng từ nhiều trang trại.

Đồ án chuyên ngành: *Nghiên cứu và phát triển giải pháp truyền dẫn, lưu trữ và phân tích dữ liệu cho vùng trồng nông
nghiệp trên nền tảng điện toán đám mây*.

## Kiến trúc

```text
Gateway theo farm ─MQTT/TLS─► AWS IoT Core ─rule─► Kafka (Amazon MSK hoặc Kafka trên EC2)
                                                     ├─► Spark trên EC2: S1 → Bronze → S2 → Silver/Quarantine → B1 → Gold → B2 → region_daily
                                                     │     (Delta Lake trên Amazon S3)
                                                     └─► Web backend (FastAPI) ─SSE─► dashboard
```

- **Truyền dẫn:** mỗi trang trại là một IoT thing với chứng chỉ X.509 riêng; IoT Policy chỉ cho gateway publish vào topic
  của chính trang trại đó. IoT rule thêm `ingest_client_id`, `iot_received_at_ms` và chuyển message vào Kafka.
- **Xử lý:** S1 ghi nguyên bản vào Bronze; S2 kiểm tra, gắn tenant, loại trùng và tách Silver/Quarantine; B1 tính chỉ số
  theo giờ và cảnh báo khô hạn/úng; B2 tính số liệu toàn vùng theo ngày với quy tắc công bố.
- **Ứng dụng:** dashboard đọc Kafka cho dữ liệu trực tiếp và đọc lakehouse cho phân tích; trợ lý AI dạng CLI trả lời câu
  hỏi của người dùng trang trại bằng các tool chỉ đọc, giới hạn theo tenant.
- **Triển khai:** Terraform cho hai kiến trúc (Kafka trên EC2, MSK), chạy từ AWS CloudShell.

## Cấu trúc repo

| Thư mục | Nội dung |
|---|---|
| [services/replayer](services/replayer/README.md) | Generator: sinh dữ liệu mô phỏng, gửi vào Kafka local hoặc IoT Core (MQTT) |
| [services/spark-jobs](services/spark-jobs/README.md) | Các job Spark S1, S2, B1, B2 và test |
| [services/web-api](services/web-api/README.md) | Backend dashboard (FastAPI) |
| [services/dashboard](services/dashboard/README.md) | Frontend dashboard (HTML/CSS/JS) |
| [services/agent](services/agent/README.md) | Trợ lý AI (CLI, OpenAI tool-calling) |
| [infra/aws/terraform](infra/aws/terraform/README.md) | Terraform cho hai kiến trúc AWS |
| [infra/aws](infra/aws/README.md) | Bucket lakehouse, IAM, cấu hình AWS dùng chung |
| `infra/docker-compose.yml` | Kafka, Spark, pipeline, generator, dashboard chạy bằng Docker |
| [cloudbench](docs/cloud-experiments.md) | Bộ kiểm thử và đo đạc trên AWS |
| [data](data/README.md), `schemas/` | Dữ liệu tham chiếu, dữ liệu mẫu, JSON Schema |
| `tools/` | Đóng gói cho CloudShell (`build_bundles.py`), kiểm tra dữ liệu mẫu |
| [report](report/README.md) | Báo cáo LaTeX |
| `docs/` | Kiến trúc, hợp đồng dữ liệu, thí nghiệm, ADR |

## Chạy local

Cần Docker và Python 3.10+.

```powershell
Copy-Item .env.example .env
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
```

Chạy pipeline liên tục trên lakehouse local (đặt `PIPELINE_STORAGE_ROOT=data/lakehouse-local-delta` trong `.env`):

```powershell
docker compose -f infra/docker-compose.yml --env-file .env --profile pipeline up -d --build s1-bronze s2-silver b1-gold b2-region
# đợi S1 sẵn sàng (khoảng 1 phút, S1 đọc từ offset mới nhất) rồi phát dữ liệu
docker compose -f infra/docker-compose.yml --env-file .env --profile tools run --rm --build generator --ticks 8 --seed 42
docker compose -f infra/docker-compose.yml --env-file .env --profile dashboard up -d --build web
```

Dashboard: `http://localhost:8000`. Kafka UI: `http://localhost:8081`.

## Chạy trên AWS

Đóng gói bằng `python tools/build_bundles.py`, rồi làm theo [docs/cloud-experiments.md](docs/cloud-experiments.md):
upload gói lên CloudShell, `terraform apply`, kiểm tra bằng `cloudbench precheck`, chạy kịch bản kiểm thử và
`terraform destroy` sau khi dùng. Dashboard trên EC2 không mở ra Internet; truy cập qua Session Manager port forwarding
(lệnh có trong output `dashboard_tunnel` của Terraform).

## Kiểm thử

```powershell
# Spark (trong container)
docker compose -f infra/docker-compose.yml --env-file .env run --rm --no-deps spark bash services/spark-jobs/tests/run_unit_tests.sh
# Backend dashboard và trợ lý AI
cd services/web-api; python -m pytest -q tests; cd ../agent; python -m pytest -q tests
```

## Tài liệu

- [docs/architecture.md](docs/architecture.md): kiến trúc, cách ly tenant, lưu trữ.
- [docs/data-contract.md](docs/data-contract.md): MQTT, Kafka topic, schema, Bronze/Silver/Gold.
- [docs/cloud-experiments.md](docs/cloud-experiments.md): chạy và đo trên AWS; kết quả: [docs/cloud-results.md](docs/cloud-results.md).
- [docs/testing.md](docs/testing.md), [docs/adr/](docs/adr/README.md).

Không commit `.env`, chứng chỉ, Terraform state, dữ liệu sinh ra hay checkpoint.
