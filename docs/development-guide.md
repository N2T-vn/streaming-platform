# Development guide

## Prerequisites

Git, Docker Compose v2, Python 3.11+ và PowerShell/bash. AWS credentials chỉ cần khi thử S3; không commit `.env` hoặc access keys.

Thiết lập môi trường Python local cho generator và contract checks:

```powershell
py -m venv .venv
& ".venv\Scripts\python.exe" -m pip install -r services/replayer/requirements.txt
& ".venv\Scripts\python.exe" -m pip install -r requirements-dev.txt
```

## Local Kafka

```powershell
Copy-Item .env.example .env
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
docker compose -f infra/docker-compose.yml --env-file .env ps
```

Host producer dùng `127.0.0.1:9092`; container dùng `kafka:29092`. Kafka UI ở `http://localhost:8081`.

## Smoke test cho collaborator

Quy trình dưới đây kiểm tra cả chuỗi **Generator → Kafka → Spark S1 → Bronze → Spark S2 → Silver → B1 → Gold** mà không dùng output mặc định. `data/lakehouse-local-smoke/` nằm trong nhóm generated data bị `.gitignore` loại khỏi Git.

### Terminal 1 — khởi động S1

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 `
  --storage-root data/lakehouse-local-smoke `
  --starting-offsets earliest `
  --trigger "5 seconds" `
  --shuffle-partitions 8
```

### Terminal 2 — generate và publish Kafka events

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/replayer/requirements.txt
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 `
  --ticks 2 `
  --event-interval-seconds 900 `
  --send-interval-seconds 2 `
  --speed 1 `
  --seed 42
```

### Terminal 3 — đọc thử Kafka và chạy S2

Kafka console consumer:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec kafka `
  /opt/kafka/bin/kafka-console-consumer.sh `
  --bootstrap-server kafka:29092 `
  --topic soil-readings `
  --from-beginning `
  --group smoke-check-soil-v1 `
  --property print.key=true `
  --property print.timestamp=true
```

Sau khi thấy message Kafka, chạy S2 ở terminal khác:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/s2_bronze_to_silver.py `
  --storage-root data/lakehouse-local-smoke `
  --trigger "5 seconds"
```

### Kiểm tra Bronze/Silver

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-local-smoke/bronze -type f"

docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-local-smoke/silver -type f"
```

### Terminal 4 — chạy B1 tạo Gold

Dừng S1/S2 bằng `Ctrl+C` sau khi dữ liệu đã được xử lý, rồi chạy:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/b1_silver_to_gold.py `
  --storage-root data/lakehouse-local-smoke
```

Kiểm tra Gold và trạng thái Git:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-local-smoke/gold -type f"

git check-ignore -v data/lakehouse-local-smoke
git status --short
```

## Generator/Replayer

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/replayer/requirements.txt
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 --ticks 2 `
  --event-interval-seconds 900 --send-interval-seconds 3 --speed 1 --seed 42
```

Generator mặc định sinh ba input topics. `--mode replay --data-dir data/sample` dùng JSONL fixtures có sẵn.

## Spark S1/S2/B1

Chạy S1 và S2 ở hai terminal riêng. Kafka connector được resolve bằng Maven/Ivy:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 --storage-root data/lakehouse-local `
  --starting-offsets earliest

docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py `
  --storage-root data/lakehouse-local
```

Sau khi streaming đã xử lý hết sample, dừng query bằng `Ctrl+C` và chạy B1:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py `
  --storage-root data/lakehouse-local
```

B1 dùng batch read và deterministic overwrite Gold; không dùng `readStream`/`writeStream`.

## Inspect và debug

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec kafka `
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 `
  --topic soil-readings --from-beginning --group debug-soil-v1 `
  --property print.key=true --property print.timestamp=true
```

Bronze/Silver/Gold là Parquet directories và có nhiều `part-*` files; không giả định một filename duy nhất. Checkpoints nằm dưới `data/lakehouse-local/checkpoints/`. Không xóa checkpoint/local data hoặc Kafka volume trong quy trình thông thường.

## S3 boundary

Local Parquet là development backend. S3 + Delta Lake, Terraform bucket/IAM, encryption và policy là target Phase 1; chỉ dùng khi đã cấu hình credentials an toàn và có test đọc/ghi/recovery. Không triển khai EC2, RDS, MSK, Glue, Athena hoặc dịch vụ AWS application khác trong Phase 1.

## CI và workflow

Mỗi thay đổi contract cần cập nhật JSON Schema/fixtures/docs cùng PR. Chạy schema, unit và integration checks trước merge. Dùng branch theo vai trò, PR có owner/reviewer, không commit secrets. Chi tiết historical ownership được tóm tắt từ team workflow cũ; quyết định kiến trúc giữ trong [docs/adr/](adr/README.md).

## Troubleshooting

- Compose báo biến rỗng: thêm `--env-file .env` vào mọi lệnh Compose.
- `spark-submit` không tìm thấy: dùng `/opt/spark/bin/spark-submit`.
- Ivy không ghi được: dùng `--conf spark.jars.ivy=/tmp/spark-ivy` và rebuild Spark image.
- Generator host không kết nối Kafka: dùng `127.0.0.1:9092`; từ container dùng `kafka:29092`.
- Reprocess có checkpoint cũ: dùng checkpoint/storage root riêng cho test; không reset production/local data tùy tiện.
