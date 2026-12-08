# Data contract

## Nguồn contract

JSON Schema máy đọc được trong [schemas/](../schemas/) và fixtures trong [data/sample/](../data/sample/) là nguồn kiểm tra message. Không đổi topic hoặc field mà không tăng version và cập nhật test cùng pull request.

## Kafka topics

| Topic | Bên ghi | Key | Nội dung |
|---|---|---|---|
| `soil-readings` | Generator (local) / IoT Rule (cloud) | `block_id` | Soil sensor reading |
| `weather-readings` | Generator (local) / IoT Rule (cloud) | `farm_id` | Weather station reading |
| `farm-activities` | Generator (local) / IoT Rule (cloud) | `block_id` | Farm activity |
| `block-metrics` | Spark, khi output topic được bật | `block_id` | Hourly block metrics |
| `alerts` | Tùy chọn (P1); Phase 1 ghi cảnh báo vào bảng Gold `block_alerts` | `block_id` | Alert events |

Input topics là phần đang được generator và S1 sử dụng. `block-metrics` và `alerts` là output contract dự phòng; Phase 1 không bắt buộc publish kết quả ngược vào Kafka — B1 ghi Gold vào lakehouse.

Kafka dùng JSON UTF-8. Local: retention mặc định 7 ngày, một broker, replication factor 1. Amazon MSK: 3 partition mỗi topic, replication factor 2, retention 24 giờ (chốt sau pilot); `auto.create.topics.enable=false`, topic được tạo thủ công. Replayer dùng `acks=all`, Kafka key dạng UTF-8 và header `schema_version`; `sent_at` là thời gian gửi thật, không phải event time.

## MQTT (AWS IoT Core)

Ở chế độ cloud, mỗi farm có một gateway (IoT thing) publish thay cho các node của farm đó.

| Thành phần | Quy ước |
|---|---|
| MQTT topic | `agristream/{farm_id}/{stream}`, với `stream` ∈ `soil-readings`, `weather-readings`, `farm-activities` |
| Client ID | Tên IoT thing của gateway |
| QoS | 1 (at-least-once) — bản trùng là hành vi dự kiến |
| Payload | Đúng schema của topic tương ứng, không đổi so với chế độ local |
| IoT Policy | Gateway chỉ được publish vào `agristream/{farm_id của thing}/*` |

IoT Rule (một rule cho mỗi stream) chuyển payload vào Kafka topic cùng tên và **bổ sung hai trường tùy chọn**:

- `ingest_client_id`: client ID đã xác thực của gateway (`clientid()`), dùng để S2 kiểm tra nguồn gửi khớp `farm_id` trong registry.
- `iot_received_at_ms`: thời điểm IoT Core nhận message (`timestamp()`, epoch milliseconds), dùng để đo độ trễ truyền dẫn.

Hai trường này vắng mặt ở chế độ local; ba JSON Schema đầu vào khai báo chúng là trường tùy chọn. Generator gửi MQTT bằng `--sink mqtt` ([services/replayer](../services/replayer/README.md#chế-độ-mqtt---sink-mqtt)). Message không chuyển được vào MSK được error action ghi vào `s3://<bucket>/iot-errors/`.

## Event fields

Mọi event có `schema_version: "1.0"` và `event_id` UUID. Timestamp là ISO-8601 có timezone.

### `soil-readings`

`node_id`, `farm_id`, `block_id`, `measured_at`, `soil_moisture_pct`, `soil_temp_c`, `soil_ec_ds_m`, `battery_v`, `rssi_dbm`.

Expected ranges: moisture 0–100%, soil temperature 5–60°C, EC 0–10 dS/m, battery 2.8–4.2V, RSSI −140 đến −30 dBm. Một số measurement có thể null; Silver giữ record và gắn quality flag.

### `weather-readings`

`station_id`, `farm_id`, `observed_at`, `air_temp_c`, `air_rh_pct`, `rain_mm`, `wind_speed_ms`, `solar_rad_wm2`.

`rain_mm` là lượng mưa trong khoảng 15 phút. Weather aggregate được tính độc lập theo farm/hour.

### `farm-activities`

`activity_id`, `farm_id`, `block_id`, `activity_type`, `performed_at`, `recorded_at`, `actor_id`, `details` và tùy chọn `note`. `details` phụ thuộc `activity_type`; Silver giữ raw JSON/`details_json` để tránh làm mất thông tin.

## Time semantics

`measured_at`, `observed_at`, `performed_at` là **event time**. `sent_at` là producer/send time. Khi replay tăng tốc, khoảng cách event time vẫn có thể là 15 phút nhưng khoảng cách gửi thật có thể là 15 giây. Benchmark latency phải đo bằng giờ thật từ `sent_at`, không dùng event time mô phỏng.

## Bronze, Silver và Gold

- **Bronze:** raw payload nguyên bản, topic, partition, offset, Kafka timestamp, key, ingestion timestamp, event/schema identity; không deduplicate và không loại invalid measurement.
- **Silver:** typed fields, normalized timestamp, trusted `tenant_id`, lineage về Bronze, `dedup_key`, `measurement_invalid_reason` và `measurement_valid`. JSON hỏng, thiếu identity/time, schema không hỗ trợ hoặc farm không có registry đi Quarantine.
- **Gold `block_hourly_metrics`:** `tenant_id`, `farm_id`, `block_id`, `window_start`, `window_end`, soil avg/min/max, soil temperature/EC avg, valid/invalid counts, completeness, weather temperature avg, rain sum và weather sample count; bổ sung `variety_code`, `days_after_sowing`, `crop_stage` (P0-13). Không có weather data phải là null; không biến thành rainfall zero.
- **Gold `block_alerts`:** cảnh báo nông học do B1 tính, cột theo [`alert.v1`](../schemas/alert.v1.schema.json) cộng `tenant_id`; `alert_id` xác định (deterministic) từ `block_id` + `alert_type` + `window_start` để chạy lại không tạo cảnh báo trùng.

## Phân tích cây mè trong Gold (P0-13)

| Kết quả | Cách tính | Nguồn tham chiếu |
|---|---|---|
| `days_after_sowing` | `date(window_start) − sowing_date` của block | `blocks.json` |
| `crop_stage` | Khoảng `from_das`–`to_das` chứa `days_after_sowing`; ngoài khoảng → `pre_sowing` hoặc `post_harvest` | `varieties.json` theo `variety_code` |
| Cảnh báo `drought_at_flowering` | `crop_stage` ∈ {`flowering`, `capsule`} **và** `soil_moisture_avg` thấp hơn ngưỡng khô hạn trong ≥ 2 giờ liên tiếp; `critical` nếu dưới wilting point | `field_capacity_pct`, `wilting_point_pct` trong `blocks.json` |
| Cảnh báo `waterlogging` | `soil_moisture_avg` ≥ ngưỡng úng trong ≥ 3 giờ liên tiếp; `critical` nếu `drainage = poor` | `field_capacity_pct`, `drainage` trong `blocks.json`; `rain_sum_mm` ghi vào evidence |

Ngưỡng khô hạn: `wilting_point + 0.5 × (field_capacity − wilting_point)` (đã cạn khoảng một nửa lượng nước hữu hiệu; 28% với đất phù sa trong `blocks.json`). Ngưỡng úng: `field_capacity + 10` điểm phần trăm (48%) — cao hơn đỉnh đường cong độ ẩm ngày bình thường của Generator (khoảng FC + 8) để không sinh cảnh báo giả. Cả hai là **giả định mô phỏng**, cấu hình ở đầu [`agronomy.py`](../services/spark-jobs/agronomy.py), được chốt ở mục 10 của [scope](scope.md) và đối chiếu tài liệu trong `docs/refer/`.

Mỗi đợt bất thường chỉ sinh **một** cảnh báo, tại giờ đầu tiên đủ số giờ liên tiếp; giờ thiếu dữ liệu ngắt đợt. Ground truth: Generator `--scenario agronomic-alerts` (xem [replayer README](../services/replayer/README.md)), kết quả mong đợi ở [`tests/expected/scenario-agronomic-alerts-seed-42.json`](../tests/expected/scenario-agronomic-alerts-seed-42.json).

## Identity và validation

`tenant_id` không được tin từ client/device. Local development dùng mapping trong [common.py](../services/spark-jobs/common.py) và danh mục farm, block, node, station trong `data/reference/`. Silver xác minh quan hệ giữa các ID này. Registry này là dữ liệu mô phỏng và chưa xác thực danh tính nguồn gửi. Duplicates hợp lệ được nhận diện bằng `topic:event_id` trong phạm vi watermark. Record sai cấu trúc đi Quarantine trước watermark, bao gồm record thiếu event time.

Ngưỡng agronomic là simulation/business assumptions dựa trên các tài liệu trong [docs/refer/](refer/), đặc biệt quy trình canh tác mè đen Bình Thuận. Không trình bày các ngưỡng mô phỏng như kết quả đo thực địa.
