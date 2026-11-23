# Spark jobs

## Vai trò

```text
Kafka → S1 Structured Streaming → Bronze
      → S2 Structured Streaming → Silver
      → B1 Spark Batch → hourly Gold
```

S1/S2 là streaming jobs; B1 chỉ dùng batch `read`/`write`. Chi tiết xem [docs/data-contract.md](../../docs/data-contract.md) và [docs/architecture.md](../../docs/architecture.md).

## Thành phần

- [s1_kafka_to_bronze.py](s1_kafka_to_bronze.py): raw Kafka payload và metadata vào local Parquet Bronze.
- [s2_bronze_to_silver.py](s2_bronze_to_silver.py): parse, validate, tenant mapping, deduplicate, quality flags và Quarantine.
- [b1_silver_to_gold.py](b1_silver_to_gold.py): aggregate soil/weather độc lập theo hourly event-time rồi join, overwrite Gold deterministic.
- [common.py](common.py): schemas, paths và development farm-to-tenant registry.
- [tests/run_tests.py](tests/run_tests.py): regression test cho malformed JSON, duplicate, invalid measurement, tenant isolation và rainfall join.

Local output nằm dưới `data/lakehouse-local/`; Parquet là backend phát triển hiện tại. S3 + Delta Lake là target Phase 1.

## Chạy local

```powershell
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
```

Terminal 1 — S1:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/spark-ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 --storage-root data/lakehouse-local `
  --starting-offsets earliest
```

Terminal 2 — S2:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py `
  --storage-root data/lakehouse-local
```

Terminal 3 — Generator host:

```powershell
& ".venv\Scripts\python.exe" services/replayer/generator.py `
  --bootstrap-server 127.0.0.1:9092 --ticks 2 `
  --event-interval-seconds 900 --send-interval-seconds 3 --speed 1 --seed 42
```

Sau khi S1/S2 xử lý xong, dừng query bằng `Ctrl+C`, rồi chạy B1:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py `
  --storage-root data/lakehouse-local
```

Regression test:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/run_tests.py
```

Không giả định Parquet directory chỉ có một `part-*` file. Checkpoint phải được giữ ổn định giữa các lần restart.
