# Spark jobs

Bốn job Spark xử lý dữ liệu từ Kafka vào lakehouse Delta Lake (thư mục local hoặc Amazon S3):

```text
Kafka (soil-readings, weather-readings, farm-activities)
  → S1 (streaming) → bronze/events
  → S2 (streaming) → silver/{soil_readings, weather_readings, farm_activities}, quarantine
  → B1 (batch)     → gold/block_hourly_metrics, gold/block_alerts
  → B2 (batch)     → gold/region_daily
```

Mỗi bảng chỉ có một job ghi. Image Spark (Spark 3.5.3, Java 17, Delta Lake 3.3.2, Kafka và S3A) được build từ
[Dockerfile](Dockerfile); package khai báo trong [conf/spark-defaults.conf](conf/spark-defaults.conf).

## Các job

| Job | File | Việc chính |
|---|---|---|
| S1 | [s1_kafka_to_bronze.py](s1_kafka_to_bronze.py) | Đọc ba topic, ghi nguyên `raw_value` kèm topic, partition, offset, Kafka timestamp, key, `ingested_at`, `event_id`, `schema_version`. Không lọc, không loại trùng. Trigger 10 giây. |
| S2 | [s2_bronze_to_silver.py](s2_bronze_to_silver.py) | Parse từng topic theo schema, gắn `tenant_id` từ registry, kiểm tra cấu trúc và giá trị đo, loại trùng theo `topic:event_id` với watermark event time 2 giờ, ghi Silver theo topic và Quarantine. |
| B1 | [b1_silver_to_gold.py](b1_silver_to_gold.py), [agronomy.py](agronomy.py) | Tổng hợp theo giờ (đất theo ô, thời tiết theo trang trại, thời tiết tổng hợp trước rồi mới join), gắn giống, ngày sau gieo, giai đoạn sinh trưởng; tính cảnh báo. Ghi đè Gold mỗi lần chạy. |
| B2 | [b2_region_daily.py](b2_region_daily.py), [region_rules.py](region_rules.py) | Số liệu toàn vùng theo ngày: diện tích, tiến độ, giống, giai đoạn, thu hoạch dự kiến, rủi ro, thời tiết, cảnh báo, bảng theo huyện. Áp dụng quy tắc công bố trước khi ghi. |

`common.py` chứa schema, đường dẫn bảng và registry farm → tenant. `query_gold.py` đọc Gold của một tenant.

## Quy tắc của S2

| Kết quả | Điều kiện |
|---|---|
| Quarantine (kèm lý do) | JSON lỗi hoặc thiếu `event_id`, sai `schema_version`, thiếu hoặc lạ `farm_id`, `ingest_client_mismatch` (gateway đã xác thực khác `farm_id` trong payload), ô/node/trạm không thuộc trang trại, thiếu hoặc sai event time, loại hoạt động không hỗ trợ, thiếu `activity_id` |
| Silver, `measurement_valid = false` | Giá trị đo ngoài khoảng hoặc thiếu (đất: độ ẩm 0–100 %, nhiệt độ 5–60 °C, EC 0–10 dS/m, pin 2,8–4,2 V, RSSI −140 đến −30 dBm; thời tiết: nhiệt độ −50–60 °C, độ ẩm 0–100 %, mưa 0–150 mm, gió 0–60 m/s, bức xạ 0–1400 W/m²) |
| Silver | Qua mọi kiểm tra |

Mỗi micro-batch được ghi kèm `txnAppId`/`txnVersion`, nên khi Spark chạy lại một batch, Delta không ghi trùng.
Watermark event time 2 giờ có thể bỏ qua event đến quá muộn so với phần còn lại của luồng; các bản ghi đó vẫn nằm
trong Bronze.

## Cảnh báo của B1

Ngưỡng theo ô: hạn = WP + 0,5 × (FC − WP), úng = FC + 10 điểm % (WP: điểm héo, FC: sức chứa đồng ruộng, trong
`data/reference/blocks.json`). Ngưỡng là giả định mô phỏng, cấu hình đầu [agronomy.py](agronomy.py).

- `drought_at_flowering`: ô đang ra hoa hoặc tạo quả, độ ẩm trung bình giờ dưới ngưỡng hạn ≥ 2 giờ liên tiếp;
  `critical` nếu dưới điểm héo.
- `waterlogging`: độ ẩm trung bình giờ ≥ ngưỡng úng ≥ 3 giờ liên tiếp; `critical` nếu đất thoát nước kém.

Mỗi đợt sinh một cảnh báo, `alert_id = block_id:alert_type:window_start`.

## Quy tắc công bố của B2

Một con số chỉ được công bố khi có ít nhất `--min-farms` trang trại đóng góp (`REGION_MIN_FARMS`, mặc định 3) và không
trang trại nào chiếm quá 70 % diện tích nhóm; giá trị được làm tròn (0,5 ha, 5 %, 0,5 °C, 1 mm). Giá trị bị ẩn được
lưu NULL kèm lý do. Bảng không có định danh trang trại.

## Chạy

Chạy liên tục bằng Docker Compose (profile `pipeline`; `PIPELINE_STORAGE_ROOT` là `s3` hoặc thư mục local):

```powershell
docker compose -f infra/docker-compose.yml --env-file .env --profile pipeline up -d --build s1-bronze s2-silver b1-gold b2-region
```

B1 chạy lại mỗi `GOLD_INTERVAL_SECONDS` (mặc định 60), B2 mỗi `REGION_INTERVAL_SECONDS` (mặc định 300). Chạy một job
riêng trong container `spark`:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/b1_silver_to_gold.py --storage-root data/lakehouse-local-delta
```

Tham số chung: `--storage-root` (`s3` = `s3://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX`, `s3://bucket/prefix` hoặc thư mục
local), `--checkpoint`. S1: `--bootstrap-server`, `--kafka-auth none|iam`, `--starting-offsets latest|earliest`. S1, S2:
`--available-now` để xử lý dữ liệu hiện có rồi dừng. Dùng storage root và checkpoint mới cho mỗi thí nghiệm độc lập.

## Kiểm thử

```powershell
docker compose -f infra/docker-compose.yml --env-file .env run --rm --no-deps spark bash services/spark-jobs/tests/run_unit_tests.sh
```

| Test | Kiểm tra |
|---|---|
| `tests/run_tests.py` | Phép biến đổi của S2 (JSON lỗi, trùng, giá trị ngoài khoảng, tenant, provenance) và phép join mưa của B1 |
| `tests/test_scope_regressions.py` | Đối chiếu farm/ô/node/trạm với registry và tổng hợp thời tiết |
| `tests/test_agronomy.py` | Giai đoạn sinh trưởng, quy tắc cảnh báo, kịch bản `agronomic-alerts` khớp kết quả mong đợi |
| `tests/test_region.py` | Quy tắc công bố và bước rút gọn của B2 |

Các test chạy trong bộ nhớ, không cần Kafka hay S3.
