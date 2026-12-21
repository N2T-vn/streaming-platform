# Spark jobs

## Local baseline theo scope hiện tại

S1 và S2 là Structured Streaming. B1 là batch. Chạy Kafka, Spark và generator theo phần “Chạy local” bên dưới. Dùng một storage root mới cho mỗi thí nghiệm độc lập và giữ checkpoint cùng output khi khởi động lại. Chỉ chạy một writer cho mỗi root.

S2 đối chiếu farm, block, node và station với danh mục trong `data/reference/`, sau đó gắn tenant theo registry local. Record sai cấu trúc đi vào Quarantine trước watermark. Bronze, Silver, Quarantine và Gold là bảng Delta Lake, chạy được trên thư mục local hoặc S3. S2 append mỗi micro-batch vào Silver/Quarantine kèm `txnAppId`/`txnVersion` (ID micro-batch), nên khi Spark thử lại cùng batch, Delta bỏ qua phần đã commit và không tạo bản trùng. Mỗi topic là một bảng riêng nên không có transaction nguyên tử giữa các topic. Watermark giới hạn việc xử lý sự kiện quá trễ và khả năng deduplicate. Cần kiểm thử phục hồi riêng trước khi kết luận về mất hoặc trùng dữ liệu.

Với phiên bản S2 trước khi tách query Quarantine, khởi tạo một storage root và checkpoint mới để chạy pipeline này. Không chạy query S2 mới trên cùng checkpoint và output của phiên bản cũ.

Đọc Gold cho một tenant bằng công cụ local:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/query_gold.py --tenant TEN-001
```

Tham số tenant chọn dữ liệu cho thí nghiệm, chưa cung cấp xác thực hay phân quyền. X.509, IoT Core, MSK, Terraform và thí nghiệm cloud vẫn thuộc các mốc tiếp theo trong `docs/scope.md`.

Để đối chiếu fixture seed 42, dùng storage root và checkpoint mới, chạy S1 với `--starting-offsets latest`, chờ S1 sẵn sàng, rồi phát bằng generator với `--ticks 4 --seed 42 --start-at 2026-01-10T08:00:00+07:00`. Chạy S2 và đợi xử lý xong, dừng S1/S2, rồi chạy B1. Với cùng storage root, chạy:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/check_baseline.py --storage-root data/lakehouse-local-delta
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/test_scope_regressions.py
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/test_agronomy.py
```

`test_agronomy.py` chạy hoàn toàn trong bộ nhớ (không cần Kafka): sinh kịch bản `agronomic-alerts`, đi qua S2 → B1 → phân tích cây mè và so với [tests/expected/scenario-agronomic-alerts-seed-42.json](../../tests/expected/scenario-agronomic-alerts-seed-42.json); đồng thời kiểm tra kịch bản `normal` cùng seed không sinh cảnh báo nào.
+
## Cách đọc README theo data flow

Đọc theo thứ tự:

    Kafka topics -> S1 -> Bronze -> S2 -> Silver/Quarantine -> B1 -> Gold -> B2 -> gold/region_daily

| Giai đoạn | Input | Việc chính | Output |
|---|---|---|---|
| S1 Kafka -> Bronze | JSON messages từ soil-readings, weather-readings, farm-activities | Ingest, giữ raw payload và Kafka lineage | Bronze (Delta) |
| S2 Bronze -> Silver | Bronze Delta, đọc streaming | Parse, chuẩn hóa, gắn tenant, validate, deduplicate | Silver Delta theo topic + Quarantine |
| B1 Silver -> Gold | Silver soil và weather batch | Aggregate theo block/farm và cửa sổ một giờ, join weather | Gold Delta |
| B2 Gold -> region_daily | Gold `block_hourly_metrics`, `block_alerts`, dữ liệu tham chiếu | Tổng hợp toàn vùng theo ngày, áp dụng quy tắc công bố | `gold/region_daily` |

### Bronze: input và output

**Input:** Kafka record gồm key, JSON value, topic, partition, offset và Kafka timestamp.

**Xử lý:** S1 không làm sạch nghiệp vụ. Nó giữ raw JSON, lấy nhanh event_id/schema_version, thêm ingested_at và ghi checkpoint.

**Output:** data/lakehouse-local-delta/bronze/events/ gồm raw_value, topic, partition, offset, kafka_timestamp, ingested_at, kafka_key, event_id và schema_version.

Bronze là lớp lưu bằng chứng nguồn. JSON lỗi, duplicate và measurement ngoài khoảng vẫn được giữ. Việc này cho phép replay, audit và thay đổi rule validation mà không mất dữ liệu gốc.

### Silver: input và output

**Input:** bảng Bronze Delta, đã có raw JSON và Kafka metadata.

**Xử lý:** S2 lọc từng topic, parse bằng schema riêng, đưa về schema chung dạng superset, gắn tenant_id, validate, tạo dedup_key và chạy watermark hai giờ.

**Output:**

    silver/soil_readings/
    silver/weather_readings/
    silver/farm_activities/
    quarantine/

Ba topic được gộp ở tầng xử lý để dùng chung metadata và quality fields, không gộp thành một bảng nghiệp vụ duy nhất. Sau khi xử lý, output vẫn tách riêng theo topic.

Silver là lớp dữ liệu đã typed và được đánh giá chất lượng:

- Structural error như JSON lỗi, thiếu event_id, farm không tồn tại hoặc sai activity type đi vào Quarantine.
- Measurement error như moisture 150% hoặc pin ngoài khoảng vẫn ở Silver nhưng có measurement_valid=false.
- Record hợp lệ có measurement_valid=true.
- Duplicate được loại theo topic:event_id.

### Gold: input và output

**Input:** Silver soil và Silver weather dạng batch. Activity Silver hiện chưa tham gia phép tính Gold.

**Xử lý:**

- Soil group theo tenant_id, farm_id, block_id và event-time window một giờ.
- Weather group theo tenant_id, farm_id và event-time window một giờ.
- Weather được aggregate trước rồi mới left join vào soil.
- Tính average/min/max, số mẫu valid/invalid và completeness.
- Ghi overwrite để cùng một Silver input tạo cùng một Gold output.
- Gắn ngữ cảnh cây mè ([agronomy.py](agronomy.py)): `variety_code`, `days_after_sowing`, `crop_stage` từ `blocks.json` và `varieties.json`.
- Tính hai cảnh báo nông học `drought_at_flowering` và `waterlogging`; mỗi đợt chỉ sinh một cảnh báo tại giờ bắt đầu thỏa điều kiện.

**Output:**

- data/lakehouse-local-delta/gold/block_hourly_metrics/
- data/lakehouse-local-delta/gold/block_alerts/ — `alert_id` xác định (`block_id:alert_type:window_start`), chạy lại B1 không tạo cảnh báo trùng.

Gold là dữ liệu đã tổng hợp để dashboard/API, không còn là từng message cảm biến. Weather thiếu được biểu diễn bằng null; rain bằng 0 chỉ có nghĩa là đã có weather record và không mưa.

## Sơ đồ chi tiết từng job

### S1 - Kafka -> Bronze

Job: s1_kafka_to_bronze.py

1. Subscribe ba topic Kafka.
2. Đọc key, value và metadata.
3. Giữ value thành raw_value.
4. Lấy event_id/schema_version nếu có.
5. Thêm ingested_at.
6. Ghi append vào bảng Bronze Delta.
7. Lưu checkpoint.

S1 mặc định trigger mỗi 10 giây. Đây là processing-time trigger: Spark gom các message mới thành micro-batch, không thay đổi event_time trong payload.

### S2 - Bronze -> Silver

Job: s2_bronze_to_silver.py

1. readStream bảng Bronze Delta (schema lấy từ Delta log).
2. Lọc soil-readings, weather-readings và farm-activities.
3. parse_topic parse từng JSON bằng schema riêng.
4. Chuẩn hóa measured_at, observed_at và performed_at thành event_time.
5. unionByName về schema superset; cột không áp dụng là null.
6. Map farm_id sang tenant_id.
7. Tạo structural_error và measurement_invalid_reason.
8. Tạo dedup_key.
9. Ghi lỗi cấu trúc vào Quarantine bằng query và checkpoint riêng.
10. Áp dụng watermark event_time hai giờ và dropDuplicates cho record hợp lệ, rồi ghi Silver theo topic.

Các ngưỡng hiện tại của soil là moisture 0–100%, soil temperature 5–60°C, EC 0–10 dS/m, battery 2.8–4.2V và RSSI -140 đến -30 dBm. Weather dùng air temperature -50–60°C, humidity 0–100%, rain 0–150 mm, wind 0–60 m/s và solar radiation 0–1400 W/m². Đây là ngưỡng kiểm tra kỹ thuật/simulation assumption, không phải kết luận nông học cho mọi ruộng.

### B1 - Silver -> Gold

Job: b1_silver_to_gold.py

1. Đọc Silver soil/weather bằng batch.
2. Loại record thiếu event_time hoặc block/farm cần thiết.
3. Aggregate soil theo block và một giờ.
4. Aggregate weather theo farm và một giờ.
5. Left join weather aggregate vào soil aggregate bằng tenant_id, farm_id và hour.
6. Tính completeness; bốn mẫu/giờ tương ứng 100% trong Generator hiện tại.
7. Gắn `variety_code`, `days_after_sowing`, `crop_stage` theo block.
8. Ghi overwrite bảng Gold Delta `block_hourly_metrics` trong một commit.
9. Tính và ghi overwrite `block_alerts`:
   - `drought_at_flowering`: `crop_stage` ∈ {flowering, capsule} và độ ẩm trung bình giờ < `WP + 0.5 × (FC − WP)` trong ≥ 2 giờ liên tiếp; `critical` nếu dưới WP.
   - `waterlogging`: độ ẩm trung bình giờ ≥ `FC + 10` điểm phần trăm trong ≥ 3 giờ liên tiếp; `critical` nếu `drainage = poor`.
   - Ngưỡng là giả định mô phỏng, cấu hình ở đầu [agronomy.py](agronomy.py).

Aggregate weather trước khi join là bắt buộc để một lượng mưa không bị nhân lên theo số block trong farm.

### B2 - Gold -> region_daily ("Thông tin chung")

Job: b2_region_daily.py (phần quy tắc thuần Python: region_rules.py)

1. Spark đọc Gold và rút gọn theo ngày (giờ Việt Nam): độ ẩm TB mỗi ô-ngày, mưa và nhiệt độ mỗi trang trại-ngày (mỗi trang trại-giờ chỉ tính một lần), số cảnh báo theo loại-ngày.
2. `region_rules.build_rows` tính cho từng ngày: quy mô, tiến độ gieo, giai đoạn sinh trưởng, cơ cấu giống, cửa sổ và sản lượng thu hoạch ước tính (từ dữ liệu tham chiếu), tỷ lệ diện tích dưới ngưỡng hạn / trên ngưỡng úng, mưa ngày và 7 ngày, nhiệt độ, cảnh báo 7 ngày, bảng theo huyện.
3. Quy tắc công bố: ít nhất `--min-farms` trang trại (`REGION_MIN_FARMS`, mặc định 3), không trang trại nào chiếm hơn 70 % diện tích nhóm, làm tròn (0,5 ha, 5 %, 0,5 °C, 1 mm). Con số bị ẩn được ghi NULL kèm lý do; bảng không có cột định danh trang trại, ô, chủ, toạ độ hay thiết bị.
4. Ghi overwrite `gold/region_daily` trong một commit (mỗi ngày có Gold một dòng; chưa có Gold thì một dòng cho hôm nay, giới hạn trong vụ).

Compose service `b2-region` (profile `pipeline`) chạy lại mỗi `REGION_INTERVAL_SECONDS` (mặc định 300). Chạy một lần: `spark-submit services/spark-jobs/b2_region_daily.py --storage-root s3 --min-farms 2`.

## Ý nghĩa schema chung ở Silver

Schema chung chỉ là khung xử lý, gồm metadata, identity, event_time, measurement columns, quality columns và tenant_id. Ví dụ weather không có soil_moisture_pct nên field đó là null; soil không có air_temp_c nên field đó là null.

Lợi ích:

- Validation và dedup dùng chung.
- Lineage từ Silver về Bronze được giữ.
- Có thể xử lý nhiều topic trong một streaming query.
- Vẫn giữ được topic để ghi output và phân tích đúng nghiệp vụ.

## Parquet và Delta Lake

Bronze, Silver, Quarantine và Gold là bảng Delta Lake ([ADR-0002](../../docs/adr/0002-use-delta-lake.md)). Dữ liệu vẫn nằm trong file Parquet, nhưng `_delta_log/` ghi lại commit nên bên đọc chỉ thấy commit đã hoàn tất, có versioning và time travel. Mỗi bảng chỉ có một job ghi (S1 → Bronze, S2 → Silver/Quarantine, B1 → Gold, B2 → `gold/region_daily`).


## Vai trò

```text
Kafka → S1 Structured Streaming → Bronze
      → S2 Structured Streaming → Silver
      → B1 Spark Batch → hourly Gold
      → B2 Spark Batch → gold/region_daily
```

S1/S2 là streaming jobs; B1 và B2 chỉ dùng batch `read`/`write`. Chi tiết xem [docs/data-contract.md](../../docs/data-contract.md) và [docs/architecture.md](../../docs/architecture.md).

## Thành phần

- [s1_kafka_to_bronze.py](s1_kafka_to_bronze.py): raw Kafka payload và metadata vào bảng Bronze Delta (local hoặc S3).
- [s2_bronze_to_silver.py](s2_bronze_to_silver.py): parse, validate, tenant mapping, deduplicate, quality flags và Quarantine.
- [b1_silver_to_gold.py](b1_silver_to_gold.py): aggregate soil/weather độc lập theo hourly event-time rồi join, overwrite Gold deterministic.
- [b2_region_daily.py](b2_region_daily.py), [region_rules.py](region_rules.py): tổng hợp toàn vùng theo ngày cho trang "Thông tin chung", áp dụng quy tắc công bố trước khi ghi.
- [common.py](common.py): schemas, paths và development farm-to-tenant registry.
- [tests/test_region.py](tests/test_region.py): quy tắc công bố (chạy được không cần Spark) và phần rút gọn bằng Spark của B2.
- [tests/run_tests.py](tests/run_tests.py): regression test cho malformed JSON, duplicate, invalid measurement, tenant isolation và rainfall join.

Output mặc định nằm dưới `data/lakehouse-local-delta/`; dùng `--storage-root s3` để ghi lên S3 (xem [development-guide](../../docs/development-guide.md#chạy-với-lakehouse-trên-s3)). Package Delta, Kafka và S3A khai báo trong [conf/spark-defaults.conf](conf/spark-defaults.conf).

## Chạy local

```powershell
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
```

Terminal 1 — S1:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit `
  services/spark-jobs/s1_kafka_to_bronze.py `
  --bootstrap-server kafka:29092 --storage-root data/lakehouse-local-delta `
  --starting-offsets earliest
```

Terminal 2 — S2:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/s2_bronze_to_silver.py `
  --storage-root data/lakehouse-local-delta --shuffle-partitions 8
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
  --storage-root data/lakehouse-local-delta
```

Regression test:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/run_tests.py
```
+
## 10. Giải thích chi tiết Bronze -> Silver

### Bronze có làm sạch không?

Không. Bronze là lớp lưu raw và lineage. S1 giữ nguyên JSON value từ Kafka cùng topic, partition, offset, Kafka timestamp, key và thời điểm ingest. S1 chỉ đọc nhanh event_id và schema_version để tiện truy vết; nó không validate đầy đủ, không deduplicate và không loại measurement bất thường.

Silver mới là lớp chuẩn hóa và kiểm tra chất lượng. Việc tách hai lớp giúp:

- Có thể replay hoặc điều tra đúng payload gốc.
- Không mất record lỗi trước khi biết lỗi là gì.
- Có thể thay đổi rule validation mà không cần đọc lại Kafka.
- Phân biệt lỗi cấu trúc với giá trị đo bất thường.

### Vì sao gộp schema ở Silver?

Ba topic có schema khác nhau nên không thể dùng một schema nghiệp vụ duy nhất. S2 vẫn parse từng topic bằng schema riêng, sau đó đưa chúng về một schema chung dạng superset để dùng chung các thao tác:

1. Giữ cùng metadata Kafka.
2. Giữ cùng identity field như event_id, farm_id, block_id.
3. Chuẩn hóa timestamp về event_time.
4. Gắn tenant_id một lần.
5. Dùng cùng logic structural validation, measurement validation và deduplication.

Cột không áp dụng cho topic đó được đặt là null. Đây là hợp nhất để xử lý, không phải hợp nhất toàn bộ dữ liệu thành một bảng output. Sau foreachBatch, S2 vẫn ghi tách thành silver/soil_readings, silver/weather_readings và silver/farm_activities.

### Soil reading

S2 đọc soil-readings bằng soil_schema() và lấy node_id, farm_id, block_id, measured_at cùng các measurement đất.

Các ngưỡng kỹ thuật hiện tại:

| Trường | Khoảng hợp lệ |
|---|---:|
| soil_moisture_pct | 0–100% |
| soil_temp_c | 5–60°C |
| soil_ec_ds_m | 0–10 dS/m |
| battery_v | 2.8–4.2V |
| rssi_dbm | -140 đến -30 dBm |

soil_moisture_pct là phần trăm độ ẩm, không phải tỷ lệ cây sống hay tỷ lệ nước tưới. soil_ec_ds_m là độ dẫn điện của đất, dùng như chỉ báo kỹ thuật về muối/chất hòa tan. Các khoảng trên là simulation/business assumptions hiện tại, không phải ngưỡng nông học áp dụng cho mọi ruộng.

Nếu soil thiếu độ ẩm, nhiệt độ hoặc EC, S2 gắn missing_soil_measurement. Nếu giá trị nằm ngoài khoảng, S2 gắn reason như soil_moisture_out_of_range. Record vẫn ở Silver nhưng measurement_valid=false; B1 không dùng nó để tính average/min/max và vẫn đếm nó trong invalid_count.

### Weather reading

S2 đọc weather-readings bằng weather_schema() và lấy station_id, farm_id, observed_at, nhiệt độ, độ ẩm, mưa, gió và bức xạ.

Các ngưỡng hiện tại:

| Trường | Khoảng hợp lệ |
|---|---:|
| air_temp_c | -50–60°C |
| air_rh_pct | 0–100% |
| rain_mm | 0–150 mm |
| wind_speed_ms | 0–60 m/s |
| solar_rad_wm2 | 0–1400 W/m² |

Weather là dữ liệu cấp farm/station, không phải cấp block. Nếu thiếu nhiệt độ, độ ẩm hoặc mưa, reason là missing_weather_measurement. rain_mm=0 là dữ liệu hợp lệ thể hiện không mưa; không có weather record mới là null ở Gold.

### Farm activity

Activity được parse theo schema activity. activity_type phải thuộc danh sách hỗ trợ như irrigation, soil_test, pest_scouting, weeding, top_dressing, sowing hoặc harvest. Type null hoặc không hỗ trợ là structural error unsupported_activity_type và đi vào Quarantine.

details có thể khác cấu trúc theo loại hoạt động, nên S2 giữ raw JSON trong details_json thay vì ép thành một schema cố định. Activity hiện được lưu Silver để phục vụ lịch sử canh tác và audit; B1 hiện chưa đưa activity vào phép tính soil/weather hourly.

### Các hàm chính của S2

- parse_topic: lọc một topic, parse raw_value theo schema riêng, giữ metadata và đổi trường thời gian thành event_time.
- prepare_silver: parse ba topic, bổ sung cột null, unionByName, map farm sang tenant, tạo các cột lỗi và dedup_key.
- write_batch: chạy cho từng micro-batch hợp lệ, loại duplicate trong batch, gắn measurement_valid và ghi Silver theo topic.
- main: đọc Bronze Delta bằng readStream, chạy query Quarantine và query Silver với checkpoint riêng. Query Silver áp dụng watermark hai giờ và deduplicate.

structural_error có nghĩa record không đáng tin về cấu trúc/identity, ví dụ JSON hỏng, thiếu event ID, farm không có registry hoặc thiếu thời gian. measurement_invalid_reason chỉ ra giá trị đo bất thường. Hai loại lỗi này cố ý được xử lý khác nhau để không làm mất dữ liệu có thể hữu ích cho audit.

## 11. Giải thích chi tiết S1 và B1

### S1

S1 là ingestion, không phải cleaning. Nó subscribe cả ba topic Kafka, đưa mỗi message vào một append-only Bronze stream và ghi checkpoint. S1 không biết soil nào tốt hay weather nào bất thường; trách nhiệm đó thuộc S2.

Trigger mặc định là 10 giây: Spark gom các message mới thành micro-batch theo processing time. Timestamp của event trong payload không quyết định thời điểm Spark chạy batch.

### B1

B1 đọc riêng Silver soil và Silver weather bằng batch. Soil được group theo tenant_id + farm_id + block_id + event-time window 1 hour; weather được group theo tenant_id + farm_id + window 1 hour.

Weather phải aggregate trước rồi mới join vào soil. Nếu join raw weather với nhiều block trước khi tính tổng mưa, một lượng mưa có thể bị nhân lên theo số block. B1 dùng left join để block vẫn xuất hiện khi weather thiếu, và để các field weather là null thay vì giả tạo thành zero.

B1 tính:

- Soil moisture average/min/max.
- Soil temperature và EC average.
- Số mẫu valid/invalid.
- Air temperature average.
- Tổng rain.
- Số weather event.
- Soil và weather completeness.

Với Generator hiện tại, event time cách nhau 15 phút nên một giờ kỳ vọng bốn soil samples và bốn weather samples. Completeness 100% nghĩa nhận đủ mẫu kỳ vọng, không đồng nghĩa cảm biến chắc chắn chính xác.

## 12. Parquet và Delta Lake

Parquet là định dạng file dạng cột có schema và nén tốt, phù hợp để Spark đọc/ghi. Nó không tự cung cấp transaction, versioning hoặc time travel.

Code đọc/ghi bằng `format("delta")`. S1 ghi Bronze bằng Delta streaming sink; S2 đọc Bronze bằng Delta streaming source và append idempotent theo ID micro-batch; B1 overwrite Gold trong một commit nên chạy lại cho kết quả xác định. Delta trên S3 dùng log store một driver, vì vậy không chạy hai bản của cùng một job vào cùng storage root.
