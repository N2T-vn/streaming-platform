# YC2 — Kiến trúc dữ liệu lớn cho truyền dẫn, lưu trữ và phân tích dữ liệu dòng

> **Mục tiêu:** so sánh các kiến trúc dữ liệu lớn phổ biến theo yêu cầu thực tế của bài toán vùng trồng, rồi chốt kiến trúc cho đồ án. **Kết luận:** dùng **Data Lakehouse (medallion Bronze/Silver/Gold) với tầng tiếp nhận kiểu Kappa** — một đường streaming duy nhất từ thiết bị vào lakehouse, kết hợp một bước batch tổng hợp đọc từ cùng dữ liệu đã làm sạch. Chi tiết ở [mục 4](#4-kết-luận-và-kiến-trúc-được-chọn).

## 1. Yêu cầu dẫn xuất từ bài toán

Từ đặc tính dữ liệu ở [YC1](01-agricultural-data.md), kiến trúc phải đáp ứng:

| ID | Yêu cầu | Nguồn gốc |
|---|---|---|
| R1 | Tiếp nhận liên tục từ nhiều thiết bị, có xác thực nguồn | Dữ liệu IoT unbounded, nhiều trang trại |
| R2 | Xử lý trùng lặp, đến muộn, sai cấu trúc mà không mất dữ liệu gốc | MQTT at-least-once, mất kết nối, cảm biến lỗi |
| R3 | Lưu lịch sử dài hạn với chi phí thấp, tách storage khỏi compute | Dữ liệu tích lũy nhiều vụ; compute chỉ bật khi cần |
| R4 | Xử lý lại (reprocess) khi sửa logic hoặc có dữ liệu muộn | Ngưỡng nông học sẽ được hiệu chỉnh |
| R5 | Tổng hợp theo cửa sổ thời gian, kết quả xác định (deterministic) khi chạy lại | Quyết định canh tác theo giờ/ngày |
| R6 | Đọc nhất quán trong lúc đang ghi | Truy vấn/agent đọc khi streaming vẫn chạy |
| R7 | Cách ly dữ liệu theo tenant | Nhiều chủ trang trại dùng chung nền tảng |
| R8 | Vận hành được bởi nhóm 3 người, chi phí cloud nhỏ | Ràng buộc đồ án |

Lưu lượng của bài toán **nhỏ** (vài chục thiết bị mỗi trang trại, chu kỳ 15 phút). Vì vậy tiêu chí quan trọng là tính đúng đắn, khả năng xử lý lại và chi phí vận hành, không phải thông lượng cực đại.

## 2. Các kiến trúc được so sánh

### 2.1. Data Warehouse truyền thống (ETL theo lô)

Dữ liệu được trích xuất định kỳ, biến đổi rồi nạp vào kho dữ liệu có schema cố định (schema-on-write), phục vụ BI bằng SQL.

- **Ưu:** truy vấn SQL nhanh, dữ liệu sạch, quản trị tốt.
- **Nhược:** độ trễ theo chu kỳ ETL; khó chứa dữ liệu bán cấu trúc (nhật ký canh tác); dữ liệu thô thường bị bỏ sau khi biến đổi nên khó xử lý lại; kho dữ liệu cloud gắn storage với compute và chi phí cao so với quy mô đồ án.

### 2.2. Data Lake

Mọi dữ liệu thô được đổ vào object storage (schema-on-read), xử lý sau bằng Spark/Hive.

- **Ưu:** rẻ, chứa được mọi định dạng, giữ dữ liệu gốc.
- **Nhược:** file Parquet/JSON thuần **không có transaction** — người đọc có thể thấy dữ liệu ghi dở, không kiểm soát schema, nhiều file nhỏ khi ghi streaming, khó cập nhật/xóa; dễ thành “data swamp” nếu không có phân tầng.

### 2.3. Kiến trúc Lambda

Hai nhánh song song: **speed layer** xử lý streaming cho kết quả gần thời gian thực, **batch layer** tính lại toàn bộ từ dữ liệu gốc để có kết quả chính xác; **serving layer** hợp nhất hai kết quả.

- **Ưu:** kết quả batch chính xác và có thể tính lại; speed layer cho độ trễ thấp.
- **Nhược:** **hai bản logic** cho cùng một phép tính (streaming và batch), dễ lệch nhau; phải vận hành hai hệ thống và hợp nhất kết quả. Chi phí phát triển và kiểm thử gấp đôi — không phù hợp nhóm 3 người.

### 2.4. Kiến trúc Kappa

Chỉ một đường xử lý streaming. Log sự kiện (Kafka) là nguồn sự thật; muốn tính lại thì phát lại (replay) log qua cùng một job.

- **Ưu:** một bản logic; xử lý lại bằng replay; phù hợp dữ liệu sự kiện.
- **Nhược:** xử lý lại phụ thuộc thời gian lưu giữ của Kafka (giữ lâu thì đắt); truy vấn lịch sử và tổng hợp lớn trên log kém hiệu quả; Kafka không phải nơi lưu trữ phân tích dài hạn.

### 2.5. Data Lakehouse (medallion)

Object storage + **định dạng bảng mở có transaction** (Delta Lake, Apache Iceberg, Apache Hudi). Dữ liệu được phân tầng **Bronze** (thô, bất biến) → **Silver** (làm sạch, chuẩn hóa) → **Gold** (tổng hợp phục vụ phân tích). Cùng một bảng có thể là đích ghi của streaming và nguồn đọc của batch.

- **Ưu:** chi phí object storage, tách storage khỏi compute; ACID nên người đọc chỉ thấy commit hoàn tất; giữ dữ liệu gốc ở Bronze nên xử lý lại từ lakehouse, không phụ thuộc retention của Kafka; kiểm soát và tiến hóa schema; time travel phục vụ kiểm toán.
- **Nhược:** cần quản lý file nhỏ (compaction), phiên bản thư viện; ghi đồng thời nhiều writer vào một bảng trên S3 cần cơ chế khóa ngoài; truy vấn tương tác không nhanh bằng kho dữ liệu chuyên dụng.

### 2.6. Cơ sở dữ liệu chuỗi thời gian làm trung tâm (TSDB)

Thiết bị ghi thẳng vào InfluxDB/TimescaleDB, dashboard đọc trực tiếp. Đây là kiến trúc phổ biến của các hệ thống giám sát IoT tự vận hành.

- **Ưu:** đơn giản, truy vấn chuỗi thời gian nhanh, có sẵn downsampling.
- **Nhược:** gắn storage với một server; khó lưu dữ liệu thô bán cấu trúc và xử lý lại; mở rộng và sao lưu do nhóm tự lo. Đây chính là mô hình “tự vận hành” mà đề tài muốn vượt qua.

## 3. So sánh theo yêu cầu

Thang đánh giá: ✅ đáp ứng tốt · 🟡 đáp ứng một phần / cần thêm công sức · ❌ không phù hợp.

| Yêu cầu | Warehouse ETL | Data Lake | Lambda | Kappa | **Lakehouse** | TSDB |
|---|---|---|---|---|---|---|
| R1 Tiếp nhận liên tục | ❌ | 🟡 | ✅ | ✅ | ✅ (qua streaming ingest) | ✅ |
| R2 Trùng/muộn/lỗi, giữ dữ liệu gốc | 🟡 | 🟡 | ✅ | 🟡 | ✅ (Bronze + quarantine) | ❌ |
| R3 Lưu dài hạn rẻ, tách compute | ❌ | ✅ | ✅ | ❌ | ✅ | ❌ |
| R4 Xử lý lại | 🟡 | 🟡 | ✅ | 🟡 (giới hạn retention) | ✅ (từ Bronze) | ❌ |
| R5 Tổng hợp deterministic khi chạy lại | ✅ | 🟡 | ✅ | 🟡 | ✅ | 🟡 |
| R6 Đọc nhất quán khi đang ghi | ✅ | ❌ | 🟡 | 🟡 | ✅ (ACID) | ✅ |
| R7 Cách ly tenant | ✅ | 🟡 | 🟡 | 🟡 | 🟡 (phân vùng + lớp truy vấn) | 🟡 |
| R8 Vận hành bởi nhóm nhỏ, chi phí thấp | ❌ | ✅ | ❌ | ✅ | ✅ | ✅ |

**Nhận xét:**

- Lambda đáp ứng đủ yêu cầu chức năng nhưng thất bại ở R8 vì hai bản logic.
- Kappa phù hợp tầng tiếp nhận nhưng yếu ở lưu trữ dài hạn và xử lý lại.
- Data Lake thuần thiếu transaction (R6) — đây là lý do lakehouse ra đời.
- TSDB phù hợp hệ thống giám sát nhỏ nhưng không đáp ứng R2–R4 và không thể hiện được giá trị cloud storage.
- Lakehouse là lựa chọn duy nhất đạt R2–R6 cùng lúc với chi phí phù hợp; R7 phụ thuộc thiết kế ở tầng xử lý và tầng truy vấn, không phải đặc tính của kiến trúc.

## 4. Kết luận và kiến trúc được chọn

**Kiến trúc của đồ án là Data Lakehouse (medallion) với tầng tiếp nhận kiểu Kappa:**

```text
Thiết bị ──MQTT──► IoT Core ──► Kafka (MSK)          ← tầng tiếp nhận kiểu Kappa
                                   │                     (một đường streaming duy nhất)
                         S1 Streaming ──► Bronze (Delta, thô, bất biến)
                         S2 Streaming ──► Silver (Delta, làm sạch) + Quarantine
                         B1 Batch     ──► Gold   (Delta, tổng hợp theo giờ)
                                   │
                          Amazon S3 — một nguồn sự thật cho phân tích
```

**Vì sao đây không phải Lambda:** B1 là batch nhưng **đọc từ Silver** — tức là đọc kết quả của chính đường streaming — chứ không phải một nhánh xử lý song song tính lại từ dữ liệu gốc bằng logic riêng. Logic làm sạch chỉ tồn tại ở S2. B1 chỉ tổng hợp, và vì ghi đè Gold nên chạy lại cho kết quả xác định.

**Vì sao giữ Kafka dù đã có lakehouse:** Kafka (MSK) làm bộ đệm tách thiết bị khỏi tầng xử lý — Spark có thể dừng/khởi động lại mà không mất dữ liệu trong khoảng retention, và nhiều consumer có thể đọc cùng luồng. Nhưng **Kafka không phải nơi lưu lâu dài**; xử lý lại dài hạn được thực hiện từ Bronze.

**Vì sao B1 là batch thay vì streaming aggregation:** Gold cần tính lại được khi có dữ liệu muộn hoặc khi sửa ngưỡng; một job batch ghi đè theo cửa sổ đơn giản và xác định hơn nhiều so với streaming aggregation có state, ở lưu lượng nhỏ của bài toán.

## 5. Lựa chọn công nghệ cho từng tầng

| Tầng | Lựa chọn | Phương án đã cân nhắc | Lý do |
|---|---|---|---|
| Tiếp nhận thiết bị | **AWS IoT Core** (MQTT/TLS, X.509) | Thiết bị ghi thẳng Kafka; Mosquitto tự vận hành | Xác thực từng thiết bị, phân quyền topic, managed; thiết bị IoT thực tế dùng MQTT chứ không dùng Kafka client — xem [ADR-0005](../adr/0005-cloud-streaming-iot-core-msk.md) |
| Message broker | **Amazon MSK Provisioned** | Kafka tự quản trên EC2; Amazon Kinesis Data Streams; MSK Serverless | Giữ nguyên API Kafka mà pipeline đã dùng; managed; Kafka action của IoT Core không hỗ trợ MSK Serverless |
| Xử lý luồng | **Spark Structured Streaming** | Apache Flink; Kafka Streams | Một engine cho cả streaming (S1/S2) và batch (B1); tích hợp sẵn Delta Lake; nhóm đã có kinh nghiệm. Flink có độ trễ thấp hơn và state mạnh hơn nhưng không cần ở chu kỳ 15 phút |
| Định dạng bảng | **Delta Lake** | Apache Iceberg; Apache Hudi | Tích hợp trực tiếp Spark streaming, không cần catalog riêng — xem [ADR-0002](../adr/0002-use-delta-lake.md) |
| Object storage | **Amazon S3** | MinIO; HDFS | Managed, độ bền cao, tách compute — xem [ADR-0001](../adr/0001-use-amazon-s3.md) |
| Truy vấn kết quả | Spark batch / DuckDB đọc Gold | Amazon Athena; kho dữ liệu | Không thêm dịch vụ khi lưu lượng truy vấn nhỏ |

## 6. Các kỹ thuật xử lý dòng áp dụng

| Kỹ thuật | Nơi áp dụng | Tài liệu tham khảo |
|---|---|---|
| Phân biệt event time / processing time | `measured_at`, `observed_at`, `performed_at` so với `sent_at`, `ingested_at` | `docs/refer/Ch5_Data Streaming.pdf` |
| Watermark cho dữ liệu đến muộn | S2 dùng watermark 2 giờ khi loại trùng | `docs/refer/Data Streaming_Watermark.pdf` |
| Cửa sổ thời gian (tumbling window) | B1 gom theo cửa sổ 1 giờ event time | `Ch5` |
| Loại trùng theo khóa | `dedup_key = topic:event_id` | — |
| Micro-batch và checkpoint | S1/S2 trigger theo thời gian, checkpoint theo query | `docs/refer/Ch7_Data Streaming tools.pdf` |
| Cấu trúc dữ liệu xác suất (tùy chọn) | Ví dụ `approx_count_distinct` (HyperLogLog) đếm thiết bị hoạt động mỗi giờ | `docs/refer/Ch6_Streaming algorithms using probilisticdata structure_ver2.pdf` |

## 7. Hạn chế và điều kiện xem xét lại

- Ghi đồng thời nhiều writer vào một bảng Delta trên S3 cần LogStore có khóa ngoài; Phase 1 tránh bằng quy tắc **một bảng — một writer**.
- Streaming ghi Delta tạo nhiều file nhỏ; cần đo (E5) và cân nhắc compaction.
- Nếu Phase 2 cần Athena/Glue hoặc nhiều engine truy vấn, cân nhắc lại Iceberg.
- Nếu yêu cầu độ trễ cảnh báo xuống mức giây, cân nhắc nhánh cảnh báo streaming riêng (vẫn đọc từ Silver) thay vì tính trong B1.
