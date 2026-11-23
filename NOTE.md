# Ghi chú trạng thái dự án Streaming Platform

## 1. Trạng thái đã hoàn thành

Luồng hiện tại đã chạy được theo mô hình:

```text
Generator Python
    -> Kafka topics
    -> Spark Structured Streaming
    -> Bronze Parquet
    -> Silver Parquet + Quarantine
    -> Spark batch
    -> Gold Parquet
```

Các phần đã hoàn thiện:

- Định nghĩa data contract cho ba topic đầu vào: `soil-readings`, `weather-readings`, `farm-activities`.
- Generator mô phỏng dữ liệu cho hai farm hợp lệ: `DT-TMU-01` và `DT-CLA-02`, với bốn block.
- Generator gửi JSON UTF-8 trực tiếp tới Kafka bằng Kafka Producer, dùng key để giữ các event cùng đối tượng cảm biến đi về cùng partition.
- Kafka chạy bằng Docker Compose, có Kafka broker, Kafka UI và bước khởi tạo topic.
- Spark job S1 đọc cả ba topic và ghi dữ liệu thô vào Bronze.
- Spark job S2 đọc Bronze, parse JSON, kiểm tra schema, chuẩn hóa kiểu dữ liệu, kiểm tra chất lượng, loại duplicate và phân loại dữ liệu lỗi.
- Dữ liệu cấu trúc sai được ghi vào Quarantine; dữ liệu có giá trị đo ngoài khoảng nhưng vẫn đúng cấu trúc vẫn được giữ ở Silver kèm cờ chất lượng.
- Spark job B1 đọc Silver và tạo Gold theo cửa sổ một giờ dựa trên event time.
- Đã bổ sung fixture deterministic, unit test cho Generator, Spark regression test, schema validator và hướng dẫn chạy cho collaborator.
- Đã chạy acceptance smoke test với dữ liệu mới: `bronze=25`, `silver_soil_readings=16`, `silver_weather_readings=8`, `silver_farm_activities=1`, `quarantine=0`, `gold=4`.

Chi tiết hợp đồng dữ liệu nằm trong [docs/data-contract.md](./docs/data-contract.md). Hướng dẫn phát triển nằm trong [docs/development-guide.md](./docs/development-guide.md), còn hướng dẫn kiểm thử nằm trong [docs/testing.md](./docs/testing.md).

## 2. Thuật ngữ dữ liệu

- **Event**: một sự kiện dữ liệu, ví dụ một lần cảm biến ghi độ ẩm đất.
- **Payload**: phần nội dung chính của event, thường là JSON.
- **Schema**: quy định event phải có những trường nào, kiểu dữ liệu gì và giá trị hợp lệ ra sao.
- **JSONL**: file có mỗi dòng là một JSON object độc lập. Đây là định dạng phù hợp để lưu fixture hoặc dữ liệu mô phỏng.
- **Event time**: thời điểm sự kiện thực sự xảy ra tại cảm biến. Trong project, đó là `measured_at`, `observed_at` hoặc `performed_at`.
- **Send time**: thời điểm Generator gửi event vào Kafka, được lưu trong `sent_at`. Send time có thể nhanh hơn event time để mô phỏng realtime.
- **Ingestion/processing time**: thời điểm hệ thống nhận và xử lý event. Kafka có timestamp riêng; S1 ghi thêm `ingested_at`.
- **Tick**: một vòng tạo dữ liệu của Generator. Mỗi tick tạo weather cho từng farm, soil cho từng block và có thể tạo activity.
- **Topic**: luồng Kafka logic, tương tự một kênh dữ liệu. Ba topic đầu vào hiện tại là soil, weather và activity.
- **Key**: giá trị định danh dùng khi publish Kafka. Generator dùng `block_id` cho soil/activity và `farm_id` cho weather.
- **Partition**: phần chia nhỏ của topic để Kafka lưu trữ và xử lý song song.
- **Offset**: số thứ tự của message trong một partition.
- **Consumer**: thành phần đọc message từ Kafka. Trong luồng chính, Spark là consumer; Kafka UI cũng có thể đọc để kiểm tra.
- **Raw data**: dữ liệu chưa được chuẩn hóa hoặc kiểm tra sâu.
- **Bronze**: lớp lưu raw data, giữ payload và metadata Kafka để có thể truy vết.
- **Silver**: lớp dữ liệu đã parse thành cột có kiểu rõ ràng, có tenant mapping, kiểm tra chất lượng và deduplication.
- **Gold**: lớp dữ liệu đã tổng hợp để phục vụ dashboard, báo cáo hoặc API.
- **Quarantine**: nơi lưu record không thể dùng an toàn, ví dụ JSON hỏng, thiếu `event_id`, sai schema hoặc thiếu định danh bắt buộc.
- **Deduplication**: loại bản ghi trùng. Khóa dedup hiện tại là `topic:event_id`.
- **Watermark**: giới hạn thời gian Spark chờ dữ liệu đến trễ. S2 dùng watermark hai giờ.
- **Checkpoint**: trạng thái Spark lưu lại để biết đã đọc đến Kafka offset nào và có thể tiếp tục sau khi restart.
- **Micro-batch**: mỗi lần Spark Structured Streaming thức dậy, lấy các message đang có rồi xử lý thành một batch nhỏ.
- **Batch processing**: chạy một lần trên dữ liệu đã tồn tại. B1 là batch job tạo Gold.
- **Window**: khoảng thời gian dùng để gom nhóm dữ liệu. Gold dùng window một giờ theo event time.
- **Tenant**: phạm vi dữ liệu của một người dùng hoặc tài khoản. Dữ liệu phải được phân tách giữa các tenant.
- **Farm, block, device/station**: farm là trang trại, block là ô trồng, device/station là thiết bị hoặc trạm sinh dữ liệu.
- **Data quality flag**: cờ cho biết giá trị đo có hợp lệ hay không, ví dụ `measurement_valid`.
- **Lineage**: khả năng truy ngược một record từ Gold về Silver, Bronze và metadata Kafka.

## 3. Generator tạo dữ liệu gì?

Generator hiện mô phỏng ba nhóm dữ liệu:

### Soil readings

Mỗi block tạo một event mỗi tick. Dữ liệu gồm độ ẩm đất, nhiệt độ đất, EC, pin, RSSI và các định danh farm/block/device. Các giá trị được sinh bằng random có seed nên có thể tái lập khi dùng cùng seed.

### Weather readings

Mỗi farm tạo một event mỗi tick. Dữ liệu gồm nhiệt độ không khí, độ ẩm không khí, lượng mưa trong 15 phút, gió và bức xạ mặt trời. Đây là dữ liệu giả lập, không lấy trực tiếp từ API thời tiết thực.

### Farm activities

Activity được tạo thưa hơn, mặc định một event sau mỗi bốn tick. Các loại hiện có gồm `irrigation`, `soil_test`, `pest_scouting`, `weeding` và `top_dressing`, kèm thông tin block, thời điểm, người thực hiện hoặc chi tiết hoạt động.

Với hai farm, bốn block, bốn tick và cấu hình mặc định:

| Nhóm | Cách tính | Số event |
|---|---:|---:|
| Soil | 4 block × 4 tick | 16 |
| Weather | 2 farm × 4 tick | 8 |
| Activity | 1 event mỗi 4 tick | 1 |
| Tổng | 16 + 8 + 1 | 25 |

Các event đều có `schema_version` và UUID `event_id`. Event time của từng topic được tạo theo dữ liệu mô phỏng, không phải thời gian thực của máy.

## 4. Thời gian streaming cụ thể

Generator tách riêng hai loại thời gian:

- `event_interval_seconds=900`: hai lần đo liên tiếp cách nhau 900 giây, tương đương 15 phút theo thời gian cảm biến.
- `send_interval_seconds=15`: hai lần gửi liên tiếp cách nhau 15 giây theo lịch mô phỏng.

Ví dụ với bốn tick, event time có thể là:

```text
08:00:00, 08:15:00, 08:30:00, 08:45:00
```

Nhưng send time có thể là:

```text
08:00:00, 08:00:15, 08:00:30, 08:00:45
```

Như vậy dữ liệu biểu diễn bốn mốc đo trong một giờ, nhưng được đẩy vào Kafka trong khoảng một phút. Đây là cách speed-up để quan sát realtime mà không phải chờ một giờ thật.

Tham số `speed` chia thời gian ngủ khi gửi. Ví dụ `speed=1000` biến khoảng chờ 15 giây thành xấp xỉ 0,015 giây. Giá trị timestamp trong payload vẫn giữ theo event time/send time đã lập lịch; chỉ tốc độ gửi thực tế thay đổi.

S1 và S2 không xử lý từng message ngay lập tức. Hai job chạy theo processing-time trigger, mặc định mỗi 10 giây. Khi một micro-batch chạy, Spark lấy các message mới đang có. Trong smoke test có thể dùng trigger 2 hoặc 5 giây để quan sát nhanh hơn.

S2 dùng watermark hai giờ để cho phép event đến trễ trong giới hạn đó. B1 không chạy liên tục; nó chạy sau khi Silver đã ổn định, gom theo cửa sổ event time một giờ rồi ghi đè Gold một cách deterministic.

## 5. Spark xử lý dữ liệu như thế nào?

### S1: Kafka -> Bronze

S1 subscribe cả ba topic, đọc Kafka key/value và metadata `topic`, `partition`, `offset`, Kafka timestamp. Payload JSON vẫn được giữ dạng raw, đồng thời lấy ra `event_id`, `schema_version` và ghi `ingested_at`. S1 ghi append vào Parquet và lưu checkpoint để không đọc lại cùng offset sau khi restart.

### S2: Bronze -> Silver

S2 đọc Bronze với schema Parquet đã suy ra trước, sau đó:

1. Parse payload theo schema tương ứng với topic.
2. Chuyển chuỗi timestamp và số đo về kiểu dữ liệu rõ ràng.
3. Gắn tenant theo farm/block mapping.
4. Kiểm tra lỗi cấu trúc: JSON hỏng, thiếu định danh, thiếu thời gian, sai schema hoặc activity type không được hỗ trợ.
5. Kiểm tra khoảng giá trị: độ ẩm, nhiệt độ, EC, pin, RSSI, mưa, gió và bức xạ.
6. Loại duplicate theo `topic:event_id` trong phạm vi watermark.
7. Ghi record lỗi cấu trúc vào Quarantine.
8. Ghi record hợp lệ vào Silver; record có số đo ngoài khoảng vẫn được giữ để audit nhưng có `measurement_valid=false` và lý do lỗi.

### B1: Silver -> Gold

B1 đọc soil và weather Silver độc lập, gom theo tenant/farm/block và cửa sổ một giờ. Soil được tính trung bình, nhỏ nhất, lớn nhất, số mẫu hợp lệ và không hợp lệ. Weather được tính nhiệt độ trung bình, tổng lượng mưa và số mẫu.

Hai kết quả được join sau khi weather đã aggregate độc lập để tránh nhân bản lượng mưa khi một farm có nhiều block. Nếu thiếu weather, các cột weather ở Gold để `null`, không tự biến thành số 0.

## 6. Các lỗi đã gặp và cách khắc phục

### `spark-submit` không tồn tại trong PATH

Image Spark không đưa executable vào PATH trong môi trường `docker compose exec`. Vì vậy lệnh `spark-submit` thất bại với `executable file not found`. Cách khắc phục là gọi đường dẫn tuyệt đối:

```text
/opt/spark/bin/spark-submit
```

### Spark không tạo được file Ivy cache khi tải package Kafka

Khi dùng `--packages`, Spark cần tải connector Kafka và ghi cache Maven/Ivy. User `spark` có thể không có quyền ghi vào `/home/spark/.ivy2`. Dockerfile đã tạo cache và cấp quyền; lệnh chạy dùng thêm:

```text
--conf spark.jars.ivy=/tmp/spark-ivy
```

### Docker Compose cảnh báo biến môi trường bị thiếu

Nếu chạy Compose mà không truyền file `.env`, các biến như `KAFKA_VERSION`, `TOPICS` và port bị thay bằng chuỗi rỗng. Cách khắc phục là tạo `.env` từ [.env.example](./.env.example) và luôn chạy với `--env-file .env`.

### S2 báo `Schema must be specified when creating a streaming source DataFrame`

Spark không cho đọc Parquet streaming nếu không có schema rõ ràng. S2 hiện đọc schema bằng static reader trước, sau đó truyền schema đó vào `readStream.schema(...)`.

### Generator không deterministic hoàn toàn dù đã đặt seed

Random số đo đã deterministic nhưng `uuid.uuid4()` lấy entropy từ hệ thống nên event ID thay đổi mỗi lần chạy. Đã thay bằng UUID được tạo từ seeded random, nhờ đó fixture và test có thể tái lập.

### Farm ID mô phỏng không khớp mapping dự án

Một số farm ID cũ không có trong mapping tenant/reference. Đã dùng hai farm hợp lệ `DT-TMU-01` và `DT-CLA-02`, với hai block cho mỗi farm.

### Smoke test với `starting-offsets=earliest` đọc cả dữ liệu cũ

`earliest` đọc toàn bộ message còn retention trong Kafka nên kết quả bị trộn với những lần test trước. Cách khắc phục là xóa dữ liệu/topic khi cần, dùng output directory riêng và dùng `starting-offsets=latest` trước khi Generator bắt đầu gửi dữ liệu mới.

### S2 chạy local chậm và tạo nhiều file nhỏ

Spark mặc định dùng 200 shuffle partitions, không phù hợp với dataset test nhỏ. Đã thêm `--shuffle-partitions`, mặc định là 8, để giảm overhead và số file output.

### Local schema validation thiếu package `jsonschema`

Validator không chạy nếu môi trường Python chưa cài dependency. Đã thêm dependency vào [requirements-dev.txt](./requirements-dev.txt), kèm hướng dẫn tạo virtual environment và cài package trong [docs/development-guide.md](./docs/development-guide.md).

### Giá trị đo không hợp lệ trong sample

Một số sample có thể cố ý chứa giá trị ngoài khoảng, ví dụ soil moisture bằng 150, để kiểm thử data quality. Đây không phải lỗi của Generator; S2 phải giữ record để audit và gắn cờ invalid thay vì làm mất dữ liệu.

## 7. Các kiểm chứng đã chạy

- Unit test Generator: `Generator contract tests passed`.
- Schema validation cho fixture deterministic: soil 16 dòng, weather 8 dòng, activity 1 dòng.
- Python compile check cho Generator, Spark jobs, tools và tests.
- Spark regression test: `Spark regression tests passed`.
- Docker Compose config check thành công.
- Acceptance smoke test end-to-end đạt đúng 25 Bronze events, 25 Silver events phân bổ 16/8/1, không có Quarantine và tạo 4 Gold rows.

Các lệnh chạy chi tiết được duy trì trong [docs/testing.md](./docs/testing.md) và [services/spark-jobs/README.md](./services/spark-jobs/README.md).

## 8. Phần hiện chưa hoàn thiện

Phần streaming local hiện đã đủ để kiểm tra luồng dữ liệu. Các phần còn lại của toàn bộ sản phẩm gồm Delta Lake/cloud storage thực tế, Terraform/IaC, backend authentication và database, dashboard dùng Gold, alerting production và benchmark tải lớn. Đây là các phần triển khai tiếp theo, không ảnh hưởng đến acceptance test local hiện tại.
