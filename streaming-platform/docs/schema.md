# Schema dữ liệu – v1

> Hợp đồng dữ liệu chung của cả nhóm. Mọi thay đổi phải được thống nhất trước khi merge và tăng `schema_version`.
> File máy đọc được: `schemas/*.schema.json` (JSON Schema 2020-12). Dữ liệu tham chiếu: `data/reference/`. Ví dụ: `data/sample/`.
>
> Cập nhật 2026-11-20: thêm mục 9–11 về định danh khách hàng, tiến hóa schema và các điểm chưa thống nhất. Các mục 1–8 giữ nguyên; JSON Schema **không** thay đổi. Mô hình khách hàng: [multi-tenancy.md](multi-tenancy.md). Hợp đồng topic: [topics.md](topics.md).

## 1. Nguyên tắc thiết kế

Dataset do nhóm tự sinh (mô phỏng), nên schema được thiết kế từ nhu cầu của hệ thống thay vì bị ràng buộc bởi một nguồn có sẵn. Các nguyên tắc:

1. **Mô phỏng đúng thiết bị thật.** Mỗi bản ghi tương ứng một lần gửi của một thiết bị cụ thể (node cảm biến đất, trạm thời tiết) hoặc một lần nhập nhật ký. Khi thay bằng IoT thật, pipeline không phải sửa.
2. **Tách dữ liệu đo và dữ liệu danh mục.** Chỉ dữ liệu phát sinh liên tục mới đi qua Kafka. Thông tin nông trại, ô trồng, giống, quy trình là bảng tham chiếu, nạp một lần.
3. **Dữ liệu thô không chứa giá trị suy diễn.** Giai đoạn sinh trưởng, cân bằng nước, rủi ro, dự báo sản lượng do Spark tính, không có trong dữ liệu sinh ra.
4. **Lỗi dữ liệu là có chủ đích.** Bộ sinh dữ liệu cố ý tạo các lỗi thường gặp của cảm biến thật (mục 6) để chứng minh pipeline xử lý được.
5. **Bám sát quy trình canh tác mè.** Ngưỡng, hoạt động và lịch canh tác lấy từ *Quy trình kỹ thuật canh tác mè đen 2 vỏ Bình Thuận*; thông tin giống lấy từ *Tổng hợp các giống mè tại Việt Nam (2026)*.

## 2. Các quyết định chính

| # | Quyết định | Lý do |
| --- | --- | --- |
| D1 | Vùng thí điểm: 3 nông trại ở Đồng Tháp, tổng 20 ô trồng | Đồng Tháp có trong cả portal mẫu và tài liệu giống; 20 ô đủ để thấy khác biệt giữa các ô mà vẫn nhẹ khi chạy local |
| D2 | Giống: ĐH-1 và HLVĐ.78 (mè đen) | Hai giống có số liệu đầy đủ trong tài liệu và được ghi nhận thích nghi ở Đồng Tháp / ĐBSCL |
| D3 | Vụ: Đông Xuân 2025–2026, gieo rải từ 01/12/2025 đến 20/12/2025 | Đúng lịch thời vụ Đông Xuân (gieo tháng 11–12); gieo rải giúp các ô ở giai đoạn khác nhau tại cùng thời điểm |
| D4 | Node cảm biến đất: 1 node/ô, gửi **15 phút/lần** | Độ ẩm đất thay đổi chậm; 10–30 phút là chu kỳ phổ biến của node LoRaWAN nông nghiệp để tiết kiệm pin |
| D5 | Trạm thời tiết: 1 trạm/nông trại, gửi **15 phút/lần** | Mưa và nhiệt độ quyết định nguy cơ úng, hạn và tốc độ sinh trưởng; cùng chu kỳ với node đất để đơn giản hóa replay |
| D6 | Độ ẩm đất theo **% thể tích (VWC, 0–100)** | Đơn vị phổ biến nhất của cảm biến độ ẩm đất điện dung |
| D7 | pH và dinh dưỡng đất lấy từ **mẫu xét nghiệm định kỳ** (hoạt động `soil_test`), không đo liên tục | Cảm biến pH ngoài đồng đắt và kém ổn định; thực tế pH được đo bằng mẫu đất |
| D8 | Thời gian sự kiện là **thời gian mô phỏng**, không đổi khi replay | Replayer giữ nguyên `measured_at`; dashboard hiển thị theo "đồng hồ mô phỏng". Replayer chỉ thêm `sent_at` (giờ thật) để đo độ trễ pipeline |
| D9 | Mã định danh toàn cục, có cấu trúc: `DT-TMU-01` (nông trại), `DT-TMU-01-B03` (ô) | Ô có mã duy nhất trên toàn hệ thống, không cần ghép khóa khi join |
| D10 | Tách 3 topic đầu vào theo nguồn dữ liệu | Ba nguồn có tần suất, cấu trúc và Kafka key khác nhau |

**Khối lượng dữ liệu ước tính** (vụ ~105 ngày, tính cả chuẩn bị đất):

| Nguồn | Số thiết bị | Bản ghi/ngày | Tổng cả vụ |
| --- | --- | --- | --- |
| Node đất | 20 | 1 920 | ~200 000 |
| Trạm thời tiết | 3 | 288 | ~30 000 |
| Nhật ký canh tác | 20 ô | — | ~400 |

Replay x100 → cả vụ chạy trong ~25 giờ; x1000 → ~2,5 giờ (phù hợp demo).

## 3. Kafka topics

| Topic | Nội dung | Bên ghi | Kafka key | Partitions |
| --- | --- | --- | --- | --- |
| `soil-readings` | Số đo node cảm biến đất | Replayer | `block_id` | 6 |
| `weather-readings` | Số đo trạm thời tiết | Replayer | `farm_id` | 3 |
| `farm-activities` | Nhật ký canh tác | Replayer | `block_id` | 3 |
| `block-metrics` | Chỉ số tổng hợp theo ô, cửa sổ 1 giờ | Spark | `block_id` | 6 |
| `alerts` | Cảnh báo (úng, hạn, lỗi cảm biến, sâu bệnh, thiếu nhật ký) | Spark | `block_id` | 3 |

Mọi message là JSON UTF-8, thời gian theo ISO 8601 có múi giờ `+07:00`.

## 4. Sự kiện streaming

### 4.1. Trường chung (envelope)

| Trường | Kiểu | Bắt buộc | Mô tả |
| --- | --- | --- | --- |
| `schema_version` | string | ✓ | `"1.0"` |
| `event_id` | string (UUID) | ✓ | Định danh duy nhất của bản ghi, dùng để loại trùng |
| `sent_at` | timestamp | | Giờ thật lúc replayer gửi; không có trong file dataset, replayer tự thêm |

### 4.2. `soil-readings`

Mỗi ô có một node đặt ở độ sâu 15 cm (vùng rễ mè).

| Trường | Kiểu | Đơn vị | Khoảng hợp lệ | Mô tả |
| --- | --- | --- | --- | --- |
| `node_id` | string | | | Ví dụ `SN-DT-TMU-01-B03` |
| `farm_id` | string | | | |
| `block_id` | string | | | |
| `measured_at` | timestamp | | | Thời điểm đo (event time) |
| `soil_moisture_pct` | number \| null | % VWC | 0–100 | Độ ẩm đất theo thể tích |
| `soil_temp_c` | number \| null | °C | 5–60 | Nhiệt độ đất |
| `soil_ec_ds_m` | number \| null | dS/m | 0–10 | Độ dẫn điện, phản ánh độ mặn và dinh dưỡng hòa tan |
| `battery_v` | number | V | 2,8–4,2 | Điện áp pin node |
| `rssi_dbm` | integer | dBm | −140 đến −30 | Cường độ tín hiệu |

Giá trị đo có thể là `null` khi cảm biến lỗi. Đây là lỗi hợp lệ mà Spark phải xử lý, không phải lỗi schema.

```json
{"schema_version":"1.0","event_id":"7f3c1e9a-2b4d-4c8e-9a1f-0d2e3b4c5a61","node_id":"SN-DT-TMU-01-B03","farm_id":"DT-TMU-01","block_id":"DT-TMU-01-B03","measured_at":"2026-01-10T08:15:00+07:00","soil_moisture_pct":27.4,"soil_temp_c":28.9,"soil_ec_ds_m":0.62,"battery_v":3.87,"rssi_dbm":-97}
```

### 4.3. `weather-readings`

| Trường | Kiểu | Đơn vị | Khoảng hợp lệ | Mô tả |
| --- | --- | --- | --- | --- |
| `station_id` | string | | | Ví dụ `WS-DT-TMU-01` |
| `farm_id` | string | | | |
| `observed_at` | timestamp | | | Event time |
| `air_temp_c` | number \| null | °C | 5–50 | |
| `air_rh_pct` | number \| null | % | 0–100 | |
| `rain_mm` | number \| null | mm | 0–150 | Lượng mưa **trong 15 phút** |
| `wind_speed_ms` | number \| null | m/s | 0–60 | |
| `solar_rad_wm2` | number \| null | W/m² | 0–1400 | Bức xạ mặt trời (mè nhạy cảm với cường độ ánh sáng) |

Spark tổng hợp theo ngày: `temp_max`, `temp_min`, `rain_sum`, và ước tính ET0 (bốc thoát hơi nước tham chiếu) để tính cân bằng nước.

### 4.4. `farm-activities`

| Trường | Kiểu | Bắt buộc | Mô tả |
| --- | --- | --- | --- |
| `activity_id` | string | ✓ | |
| `farm_id`, `block_id` | string | ✓ | |
| `activity_type` | enum | ✓ | Xem bảng dưới |
| `performed_at` | timestamp | ✓ | Thời điểm thực hiện (event time) |
| `recorded_at` | timestamp | ✓ | Thời điểm ghi nhật ký; ghi muộn → `recorded_at` trễ hơn nhiều ngày |
| `actor_id` | string | ✓ | Người thực hiện |
| `details` | object | ✓ | Cấu trúc theo `activity_type` |
| `note` | string | | Ghi chú tự do |

| `activity_type` | Trường trong `details` |
| --- | --- |
| `land_prep` | `plow_depth_cm`, `bed_height_cm` |
| `basal_fertilizing` | `products[]` (`name`, `amount_kg_ha`), `n_kg_ha`, `p2o5_kg_ha`, `k2o_kg_ha`, `lime_kg_ha`, `organic_kg_ha` |
| `sowing` | `variety_code`, `seed_lot`, `method` (`row`/`broadcast`), `seed_rate_kg_ha`, `row_spacing_cm`, `plant_spacing_cm` |
| `thinning` | `plants_per_hill`, `density_plants_m2` |
| `top_dressing` | `round` (1/2), `products[]`, `n_kg_ha`, `k2o_kg_ha` |
| `irrigation` | `method` (`sprinkler`/`furrow`), `water_mm` |
| `weeding` | `method` (`manual`/`tool`/`herbicide`), `herbicide` |
| `pest_scouting` | `pest` (enum), `disease` (enum), `severity` (0–3), `affected_pct` |
| `spraying` | `product`, `target`, `dose_per_ha` |
| `soil_test` | `ph`, `ec_ds_m`, `organic_matter_pct`, `n_pct`, `p2o5_mg_100g`, `k2o_mg_100g` |
| `harvest` | `harvested_area_ha`, `seed_yield_kg`, `grain_moisture_pct`, `impurity_pct` |

Enum sâu bệnh theo quy trình: `pest` ∈ {`none`, `spiny_caterpillar` (sâu gai), `cutworm` (sâu xám), `aphid` (rệp), `stem_borer` (sâu đục thân), `stink_bug` (bọ xít)}; `disease` ∈ {`none`, `leaf_spot` (đốm khô), `wilt` (héo khô), `virus`}.

## 5. Dữ liệu tham chiếu (`data/reference/`)

| File | Nội dung | Trường chính |
| --- | --- | --- |
| `varieties.json` | Giống mè | `code`, `seed_color`, `growth_days`, `yield_t_ha`, `oil_content_pct`, `stages[]` (giai đoạn theo số ngày sau gieo) |
| `farms.json` | Nông trại và thiết bị | `farm_id`, `name`, `owner`, `province`, `district`, `lat`, `lon`, `station_id` |
| `blocks.json` | Ô trồng | `block_id`, `farm_id`, `area_ha`, `variety_code`, `sowing_date`, `soil_type`, `field_capacity_pct`, `wilting_point_pct`, `drainage`, `node_id` |
| `protocol.json` | Quy trình chuẩn | `activity_type`, `day_offset` (so với ngày gieo), `required`, giá trị khuyến cáo |
| `season.json` | Vụ sản xuất | `season_id`, khoảng thời gian, mục tiêu sản lượng |

`field_capacity_pct` (độ ẩm đồng ruộng) và `wilting_point_pct` (điểm héo) theo từng ô cho phép Spark phát hiện úng và hạn đúng với loại đất, thay vì dùng một ngưỡng chung.

## 6. Tình huống trong dữ liệu sinh

### 6.1. Lỗi dữ liệu (kiểm tra tầng Bronze → Silver)

| Tình huống | Tỉ lệ / quy mô | Spark cần |
| --- | --- | --- |
| Giá trị thiếu (`null`) | ~1% bản ghi | Đánh dấu, không tính vào trung bình |
| Giá trị vô lý (ví dụ độ ẩm 150%) | ~0,2% | Đánh dấu `is_valid = false` |
| Bản ghi trùng (cùng `event_id`) | ~0,5% | Loại trùng |
| Bản ghi đến trễ (tới 2 giờ event time) | ~1% | Watermark |
| Cảm biến "đứng" (giá trị không đổi ≥ 6 giờ) | 1 ô | Cảnh báo lỗi cảm biến |
| Node mất kết nối (không gửi > 72 giờ) | 1 ô | Cảnh báo mất dữ liệu |
| Pin yếu dần (< 3,3 V) | 1 ô | Cảnh báo bảo trì |

### 6.2. Tình huống canh tác (kiểm tra tầng Gold và cảnh báo)

| Tình huống | Quy mô | Dấu hiệu trong dữ liệu |
| --- | --- | --- |
| Úng sau mưa lớn | 2 ô thoát nước kém | Mưa > 50 mm/ngày; độ ẩm đất > độ ẩm đồng ruộng kéo dài > 24 giờ |
| Hạn khi ra hoa | 1 ô | Không có `irrigation` trong giai đoạn ra hoa; độ ẩm đất tiến về điểm héo |
| Sâu bệnh bùng phát | 1 ô | `pest_scouting` với `severity` ≥ 2, sau đó có `spraying` |
| Bỏ sót bón thúc | 2 ô | Thiếu `top_dressing` vòng 2 |
| Ghi nhật ký muộn | 2 ô | `recorded_at` trễ hơn `performed_at` ≥ 5 ngày |

## 7. Ngưỡng nghiệp vụ

| Quy tắc | Ngưỡng | Nguồn |
| --- | --- | --- |
| Nhiệt độ thích hợp | 25–30 °C; dưới 20 °C sinh trưởng chậm | Quy trình Bình Thuận |
| Lượng mưa cả vụ | 500–600 mm | Quy trình Bình Thuận |
| pH đất phù hợp | 5,5–7,5 | Quy trình Bình Thuận |
| Úng | Độ ẩm > `field_capacity_pct` liên tục > 24 giờ | Mè rất sợ úng (quy trình) |
| Hạn khi ra hoa | Độ ẩm < `wilting_point_pct` + 5 trong giai đoạn ra hoa | "Tuyệt đối không để hạn khi đang ra hoa" (quy trình) |
| Bón thúc | Lần 1 ngày 15, lần 2 ngày 25 sau gieo (±3 ngày) | Quy trình Bình Thuận |
| Chất lượng hạt khi thu hoạch | Ẩm độ ≤ 7%, tạp chất ≤ 1% | Quy trình Bình Thuận (tiêu chuẩn hạt mè) |

## 8. Đầu ra của Spark

### 8.1. `block-metrics` (Gold, cửa sổ 1 giờ theo ô)

| Trường | Mô tả |
| --- | --- |
| `block_id`, `farm_id` | |
| `window_start`, `window_end` | Cửa sổ thời gian |
| `soil_moisture_avg`, `soil_moisture_min`, `soil_moisture_max` | % VWC, chỉ tính bản ghi hợp lệ |
| `soil_temp_avg`, `soil_ec_avg` | |
| `air_temp_avg`, `rain_sum_mm` | Từ trạm thời tiết của nông trại |
| `valid_count`, `invalid_count` | Số bản ghi hợp lệ / không hợp lệ trong cửa sổ |
| `days_after_sowing`, `crop_stage` | Tính từ `sowing_date` và `varieties.stages` |
| `moisture_status` | `waterlogged` / `optimal` / `dry` / `critical_dry` / `unknown` |

### 8.2. `alerts`

| Trường | Mô tả |
| --- | --- |
| `alert_id`, `block_id`, `farm_id` | |
| `alert_type` | `waterlogging`, `drought_at_flowering`, `sensor_stuck`, `node_offline`, `low_battery`, `pest_outbreak`, `missing_activity`, `late_diary` |
| `severity` | `info` / `warning` / `critical` |
| `detected_at` | Event time lúc phát hiện |
| `message` | Mô tả ngắn bằng tiếng Việt |
| `evidence` | Giá trị liên quan (ví dụ độ ẩm, số giờ) |

## 9. Định danh và danh tính khách hàng

| Định danh | Định dạng | Ví dụ | Có trong payload thiết bị | Gắn ở đâu |
| --- | --- | --- | --- | --- |
| `tenant_id` | `TEN-` + 3 chữ số | `TEN-001` | **Không** | Silver, tra từ sổ đăng ký thiết bị trong PostgreSQL |
| `farm_id` | `<tỉnh>-<huyện>-<số>` | `DT-TMU-01` | Có | Thiết bị gửi; Silver kiểm tra khớp sổ đăng ký |
| `block_id` (ô / plot) | `<farm_id>-B<số>` | `DT-TMU-01-B03` | Có (`soil-readings`, `farm-activities`) | Như trên |
| `node_id` | `SN-<block_id>` | `SN-DT-TMU-01-B03` | Có | Khóa tra sổ đăng ký |
| `station_id` | `WS-<farm_id>` | `WS-DT-TMU-01` | Có | Khóa tra sổ đăng ký |
| `event_id` | UUID | | Có | Định danh bản ghi, dùng loại trùng |
| `alert_id` | Chuỗi tất định từ ô, loại, thời điểm | `ALT-DT-TMU-01-B03-waterlogging-20260112T1400` | — | Spark sinh ở Gold |

Thuật ngữ: tài liệu mới dùng "ô (plot)" cho đơn vị canh tác; dữ liệu và schema giữ tên trường `block_id`. Hai cách gọi chỉ cùng một thực thể.

Các bảng Silver và Gold có thêm cột `tenant_id` không nằm trong JSON Schema đầu vào. Đây là cột do nền tảng gắn, không phải trường của sự kiện.

## 10. Thời gian, kiểm tra hợp lệ và tiến hóa schema

**Thời gian.** Mọi timestamp theo ISO 8601 với offset `+07:00` (ràng buộc bằng `pattern` trong schema). Ý nghĩa từng loại thời gian: [data-flow.md](data-flow.md#9-các-khái-niệm-thời-gian).

**Hai lớp kiểm tra hợp lệ:**

| Lớp | Kiểm tra | Hậu quả khi sai |
| --- | --- | --- |
| Cấu trúc (JSON Schema) | Đủ trường bắt buộc, đúng kiểu, đúng định dạng định danh và timestamp | Bản ghi vào `silver.quarantine` |
| Nghiệp vụ (Spark, Silver) | Giá trị trong khoảng hợp lệ ở mục 4 và mục 7 | Bản ghi giữ ở Silver với `is_valid = false`, `invalid_reason` |

JSON Schema chủ ý **không** đặt khoảng giá trị cho số đo (cho phép `null` và số bất kỳ), vì giá trị vô lý là lỗi dữ liệu cần đếm và cảnh báo, không phải bản ghi hỏng.

**Tiến hóa schema:** theo [topics.md](topics.md#5-thay-đổi-schema). Thêm trường tùy chọn → giữ major, cập nhật schema và dữ liệu mẫu cùng một pull request; đổi tên, xóa, đổi kiểu → file `*.v2.schema.json`, bên đọc hỗ trợ song song trong thời gian chuyển đổi.

## 11. Điểm chưa thống nhất (TODO)

| ID | Vấn đề | Đề xuất | Người quyết định |
| --- | --- | --- | --- |
| S-1 | `block-metrics.v1` và `alert.v1` có `additionalProperties: false` và không có `tenant_id`, nên Spark chưa thể đưa `tenant_id` vào message đầu ra | Phiên bản 1.1: thêm `tenant_id` dạng tùy chọn; trước khi có 1.1, backend suy ra tenant từ `block_id` | Cloud/DevOps + FullStack |
| S-2 | Timestamp bắt buộc offset `+07:00`; thiết bị thật thường gửi UTC (`Z`) | Phase 2 nới `pattern` để chấp nhận mọi offset, chuẩn hóa ở Silver | Cloud/DevOps |
| S-3 | `schema_version` có ở cả body message và Kafka header ([topics.md](topics.md)) | Giữ body là nguồn chính; header chỉ để định tuyến | Cloud/DevOps |
| S-4 | `gold.daily_block_summary` chỉ mô tả trong [ai-query-contract.md](ai-query-contract.md), chưa có JSON Schema | Thêm `daily-block-summary.v1.schema.json` khi AI chốt cột | AI |
| S-5 | Dữ liệu tham chiếu (`data/reference/*.json`) chưa có schema, và sẽ được chuyển vào PostgreSQL | Định nghĩa bảng PostgreSQL bằng migration; JSON giữ làm seed | FullStack |
| S-6 | `farm-activities` ở Phase 2 do người dùng nhập qua web thay vì replayer | Backend ghi vào topic sau khi xác thực; giữ cùng schema | FullStack |
