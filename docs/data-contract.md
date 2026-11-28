# Data contract

## Nguồn contract

JSON Schema máy đọc được trong [schemas/](../schemas/) và fixtures trong [data/sample/](../data/sample/) là nguồn kiểm tra message. Không đổi topic hoặc field mà không tăng version và cập nhật test cùng pull request.

## Kafka topics

| Topic | Bên ghi | Key | Nội dung |
|---|---|---|---|
| `soil-readings` | Generator/Replayer | `block_id` | Soil sensor reading |
| `weather-readings` | Generator/Replayer | `farm_id` | Weather station reading |
| `farm-activities` | Generator/Replayer | `block_id` | Farm activity |
| `block-metrics` | Spark, khi output topic được bật | `block_id` | Hourly block metrics |
| `alerts` | Spark, khi alert job được bật | `block_id` | Alert events |

Input topics là phần đang được generator và S1 sử dụng. `block-metrics` và `alerts` là output contract; local B1 hiện ghi Gold Parquet.

Kafka dùng JSON UTF-8, retention local mặc định 7 ngày, một broker/replication factor 1. Replayer dùng `acks=all`, Kafka key dạng UTF-8 và header `schema_version`; `sent_at` là thời gian gửi thật, không phải event time.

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
- **Gold:** `tenant_id`, `farm_id`, `block_id`, `window_start`, `window_end`, soil avg/min/max, soil temperature/EC avg, valid/invalid counts, completeness, weather temperature avg, rain sum và weather sample count. Không có weather data phải là null; không biến thành rainfall zero.

## Identity và validation

`tenant_id` không được tin từ client/device. Local development dùng mapping trong [common.py](../services/spark-jobs/common.py) và danh mục farm, block, node, station trong `data/reference/`. Silver xác minh quan hệ giữa các ID này. Registry này là dữ liệu mô phỏng và chưa xác thực danh tính nguồn gửi. Duplicates hợp lệ được nhận diện bằng `topic:event_id` trong phạm vi watermark. Record sai cấu trúc đi Quarantine trước watermark, bao gồm record thiếu event time.

Ngưỡng agronomic là simulation/business assumptions dựa trên các tài liệu trong [docs/refer/](refer/), đặc biệt quy trình canh tác mè đen Bình Thuận. Không trình bày các ngưỡng mô phỏng như kết quả đo thực địa.
