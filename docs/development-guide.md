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

Quy trình dưới đây kiểm tra cả chuỗi **Generator → Kafka → Spark S1 → Bronze → Spark S2 → Silver → B1 → Gold** mà không dùng output mặc định. `data/lakehouse-delta-smoke/` nằm trong nhóm generated data bị `.gitignore` loại khỏi Git.

### Terminal 1 — khởi động S1

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 `
  --storage-root data/lakehouse-delta-smoke `
  --starting-offsets earliest `
  --trigger "5 seconds"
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
  --storage-root data/lakehouse-delta-smoke `
  --trigger "5 seconds"
```

### Kiểm tra Bronze/Silver

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-delta-smoke/bronze -type f"

docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-delta-smoke/silver -type f"
```

### Terminal 4 — chạy B1 tạo Gold

Dừng S1/S2 bằng `Ctrl+C` sau khi dữ liệu đã được xử lý, rồi chạy:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/b1_silver_to_gold.py `
  --storage-root data/lakehouse-delta-smoke
```

Kiểm tra Gold và trạng thái Git:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  sh -lc "find data/lakehouse-delta-smoke/gold -type f"

git check-ignore -v data/lakehouse-delta-smoke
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

Chạy S1 và S2 ở hai terminal riêng. Kafka connector, Delta Lake và S3A đã được tải sẵn khi build image (`services/spark-jobs/conf/spark-defaults.conf`); không thêm `--packages`, vì tham số đó thay thế danh sách package và làm mất Delta:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 --storage-root data/lakehouse-local-delta `
  --starting-offsets earliest

docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py `
  --storage-root data/lakehouse-local-delta
```

Sau khi streaming đã xử lý hết sample, dừng query bằng `Ctrl+C` và chạy B1:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py `
  --storage-root data/lakehouse-local-delta
```

B1 dùng batch read và deterministic overwrite Gold; không dùng `readStream`/`writeStream`.

## Inspect và debug

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec kafka `
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 `
  --topic soil-readings --from-beginning --group debug-soil-v1 `
  --property print.key=true --property print.timestamp=true
```

Bronze, Silver, Quarantine và Gold là bảng Delta: mỗi thư mục có `_delta_log/` và nhiều file `part-*.parquet`. Luôn đọc bằng `format("delta")`; đọc thẳng file Parquet có thể ra cả dữ liệu đã bị thay thế. `tests/inspect_outputs.py` in số dòng, số file và dung lượng từng bảng. Checkpoints nằm dưới `data/lakehouse-local-delta/checkpoints/`. Không xóa checkpoint/local data hoặc Kafka volume trong quy trình thông thường.

## Chạy với lakehouse trên S3

Mọi job nhận `--storage-root` là thư mục local, `s3a://<bucket>/<prefix>`, hoặc chữ `s3`. Với `s3`, job ghép `s3a://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX` từ `.env` (Compose truyền các biến này cùng `AWS_REGION` và access key vào container Spark). Trên EC2 để trống access key; S3A tự dùng instance role.

Acceptance test seed 42 trên S3 (Kafka phải sạch, xem [testing.md](testing.md#xóa-toàn-bộ-message-kafka-và-tạo-lại-topics)). `--available-now` làm S1 và S2 xử lý hết dữ liệu đang có rồi tự dừng, nên các lệnh chạy lần lượt trong một terminal:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark

# 1. Phát fixture seed 42 vào Kafka
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 --ticks 4 --seed 42 `
  --start-at 2026-01-10T08:00:00+07:00 --send-interval-seconds 1 --speed 100

# 2. S1 -> Bronze, S2 -> Silver/Quarantine, B1 -> Gold
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 --storage-root s3 --starting-offsets earliest --available-now
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py --storage-root s3 --available-now
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py --storage-root s3

# 3. Đối chiếu fixture và xem số file/dung lượng
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/check_baseline.py --storage-root s3
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/inspect_outputs.py --storage-root s3
```

Bỏ `--available-now` để S1/S2 chạy liên tục như streaming thật. Mỗi người dùng `LAKEHOUSE_PREFIX` riêng (`dev-<tên>`); policy `iam-policy-dev.json` chỉ cho ghi các prefix `dev/` và `dev-*`. Muốn chạy lại từ đầu thì đổi sang prefix mới (ví dụ `dev-<tên>-2`), không xóa checkpoint mà giữ bảng.

## Chạy pipeline streaming tự động (local Kafka, lakehouse trên S3)

Profile `pipeline` của Compose chạy sẵn ba job: `s1-bronze` và `s2-silver` chạy liên tục, `b1-gold` tính lại Gold mỗi `GOLD_INTERVAL_SECONDS` giây (mặc định 60) trong một Spark session. Cả ba tự khởi động lại khi lỗi và đọc tiếp từ checkpoint. `s2-silver` tự chờ đến khi S1 tạo xong bảng Bronze; `b1-gold` tự chờ đến khi có Silver.

`.env` cần: `MSK_BOOTSTRAP_SERVERS=` (để trống), `KAFKA_AUTH=none`, access key của user dev, `LAKEHOUSE_PREFIX` mới cho mỗi lần demo (ví dụ `dev-nttai-stream-01`), `PIPELINE_STORAGE_ROOT=s3`, `WEB_STORAGE_ROOT=s3`.

```powershell
function dc { docker compose -f infra/docker-compose.yml --env-file .env @args }

# 1. Kafka trước, chờ kafka-init tạo topic xong (S1 không thấy topic tạo sau nó trong vài phút đầu)
dc up -d kafka kafka-init kafka-ui
dc wait kafka-init

# 2. S1, S2, B1 và dashboard
dc --profile pipeline --profile dashboard up -d --build
dc ps
dc logs -f s1-bronze          # Ctrl+C chỉ thoát xem log, job vẫn chạy

# 3. Mở http://localhost:8000 (dashboard web, services/web-api), rồi phát dữ liệu (mỗi 5 giây một mốc đo 15 phút)
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 --ticks 288 --seed 7 `
  --event-interval-seconds 900 --send-interval-seconds 5 --speed 1

# 4. Dừng (checkpoint giữ nguyên, bật lại sẽ chạy tiếp)
dc --profile pipeline --profile dashboard stop
dc stop kafka kafka-ui
```

Mỗi job là một Spark driver riêng, khoảng 1–1,5 GB RAM; cả stack cần khoảng 5–6 GB cho Docker. Máy 8 GB thì đặt `SPARK_DRIVER_MEMORY=768m`. Không để pipeline chạy qua đêm khi ghi lên S3: mỗi micro-batch 10 giây là vài file nhỏ và vài chục request S3.

Trên EC2 với MSK, chạy đúng ba job mà không bật Kafka local: `dc --profile pipeline up -d --build s1-bronze s2-silver b1-gold`.

## Chạy với Amazon MSK trên EC2

Ở giai đoạn có MSK, Spark và Generator chạy trên EC2 trong cùng VPC với MSK, xác thực IAM bằng instance role. Kafka container local không được khởi động (`spark` không phụ thuộc `kafka`).

```bash
# .env trên EC2 (không đặt AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY):
#   LAKEHOUSE_BUCKET=..., LAKEHOUSE_PREFIX=exp-msk-01
#   MSK_BOOTSTRAP_SERVERS=b-1.xxx.kafka.ap-southeast-1.amazonaws.com:9098,b-2...:9098
#   KAFKA_AUTH=iam
dc() { docker compose -f infra/docker-compose.yml --env-file .env "$@"; }
dc up -d --build spark
dc run --rm generator --create-topics --topics-only
dc run --rm generator --ticks 4 --seed 42 --start-at 2026-01-10T08:00:00+07:00 --send-interval-seconds 1 --speed 1
dc exec spark /opt/spark/bin/spark-submit services/spark-jobs/s1_kafka_to_bronze.py --storage-root s3 --starting-offsets earliest --available-now
dc exec spark /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py --storage-root s3 --available-now
dc exec spark /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py --storage-root s3
dc exec spark /opt/spark/bin/spark-submit services/spark-jobs/tests/check_baseline.py --storage-root s3
```

S1 lấy `KAFKA_BOOTSTRAP_SERVERS` và `KAFKA_AUTH` từ môi trường (Compose ghép từ `MSK_BOOTSTRAP_SERVERS`, `KAFKA_AUTH`); có thể ghi đè bằng `--bootstrap-server`, `--kafka-auth`. Thư viện `aws-msk-iam-auth` nằm trong `conf/spark-defaults.conf`. Mỗi lần tạo cluster MSK mới, offset cũ không còn giá trị: dùng `LAKEHOUSE_PREFIX` mới để checkpoint S1 bắt đầu lại.

## CI và workflow

Mỗi thay đổi contract cần cập nhật JSON Schema/fixtures/docs cùng PR. Chạy schema, unit và integration checks trước merge. Dùng branch theo vai trò, PR có owner/reviewer, không commit secrets. Chi tiết historical ownership được tóm tắt từ team workflow cũ; quyết định kiến trúc giữ trong [docs/adr/](adr/README.md).

## Troubleshooting

- Compose báo biến rỗng: thêm `--env-file .env` vào mọi lệnh Compose.
- `spark-submit` không tìm thấy: dùng `/opt/spark/bin/spark-submit`.
- Lỗi thiếu class Delta/S3A (`DeltaSparkSessionExtension`, `S3AFileSystem`): rebuild image (`up -d --build spark`) và bỏ `--packages` khỏi lệnh `spark-submit`.
- S3 báo `AccessDenied`: kiểm tra `LAKEHOUSE_PREFIX` bắt đầu bằng `dev-` và chạy `make check-s3`.
- Root cũ dạng Parquet (`data/lakehouse-local`, `data/lakehouse-local-smoke`) không dùng chung được với Delta; root mặc định mới là `data/lakehouse-local-delta`, smoke test dùng `data/lakehouse-delta-smoke`.
- Generator host không kết nối Kafka: dùng `127.0.0.1:9092`; từ container dùng `kafka:29092`.
- Reprocess có checkpoint cũ: dùng checkpoint/storage root riêng cho test; không reset production/local data tùy tiện.
