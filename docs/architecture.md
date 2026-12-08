# Kiến trúc hệ thống

> Kiến trúc đề xuất cho Phase 1 (YC5). Lý do chọn kiến trúc lakehouse và so sánh với các phương án khác nằm ở [research/02-big-data-architecture.md](research/02-big-data-architecture.md). Phạm vi và tiêu chí nghiệm thu nằm ở [scope.md](scope.md).

## 1. Định hướng

Hệ thống là một **nền tảng cloud streaming** cho dữ liệu vùng trồng mè: **truyền dẫn** qua AWS IoT Core và Amazon MSK, **xử lý** bằng Spark (Structured Streaming + Batch) trên EC2, **lưu trữ** trong Data Lakehouse Delta Lake trên Amazon S3. Lớp ứng dụng được giản lược: kết quả được khai thác qua công cụ truy vấn theo tenant (CLI/notebook) và một dashboard vận hành chỉ đọc cho nhóm nghiên cứu; AI agent dừng ở mức nghiên cứu và thiết kế ([ADR-0007](adr/0007-ai-agent-research-only.md)). Không có website cho người dùng cuối trong P0.

```mermaid
flowchart LR
    subgraph Edge["Thiết bị mô phỏng"]
        G[Generator / Replayer<br/>gateway theo farm, X.509]
    end
    subgraph AWS["AWS ap-southeast-1"]
        IOT[AWS IoT Core<br/>MQTT/TLS · IoT Policy · Rules]
        ERR[(S3 iot-errors/)]
        MSK[Amazon MSK Provisioned<br/>soil / weather / activities]
        subgraph EC2["EC2 — Spark (Docker)"]
            S1[S1 Streaming]
            S2[S2 Streaming]
            B1[B1 Batch<br/>hourly + crop stage + alerts]
        end
        subgraph S3["Amazon S3 — Delta Lake"]
            BR[(Bronze)]
            SI[(Silver)]
            QU[(Quarantine)]
            GO[(Gold)]
        end
    end
    subgraph Consume["Khai thác kết quả"]
        Q[Query CLI / notebook]
        AG[AI agent<br/>chỉ thiết kế, chưa triển khai]
    end
    REF[(Reference data<br/>farms · blocks · varieties · protocol)]

    G -- MQTT QoS1 --> IOT
    IOT -- Kafka action<br/>SASL/SCRAM --> MSK
    IOT -. error action .-> ERR
    MSK -- IAM auth --> S1 --> BR --> S2
    S2 --> SI
    S2 --> QU
    SI --> B1 --> GO
    REF --> S2
    REF --> B1
    GO --> Q
    GO --> AG
    REF --> AG
```

**Chế độ phát triển (local):** Generator ghi thẳng vào Kafka Docker, Spark chạy trong Docker Compose và ghi local Parquet/Delta hoặc S3 prefix `dev*/`. Cùng topic, cùng schema, cùng code Spark; chỉ khác cấu hình kết nối. Chế độ này dùng cho phát triển, CI và làm baseline thí nghiệm.

## 2. Ranh giới xử lý bắt buộc

- **S1** đọc ba Kafka input topics bằng `readStream`, giữ raw JSON và Kafka metadata, ghi Bronze. Không lọc, không loại trùng.
- **S2** đọc Bronze bằng `readStream`, parse/validate/normalize, gắn `tenant_id` từ registry tin cậy, loại trùng theo `topic:event_id` trong watermark, ghi Silver và Quarantine.
- **B1** đọc Silver bằng batch `read`, tổng hợp hourly Gold, gắn giai đoạn sinh trưởng và tính hai cảnh báo nông học (P0-13), rồi ghi đè kết quả để chạy lại cho kết quả xác định.
- Gold không được tạo bằng streaming. Weather phải được tổng hợp riêng theo farm/giờ trước khi join với soil theo block để không nhân đôi lượng mưa.

## 3. Trách nhiệm thành phần

| Thành phần | Trách nhiệm | Không làm |
|---|---|---|
| Generator/Replayer | Sinh hoặc phát lại event JSON có seed; publish MQTT (cloud) hoặc Kafka (local); ghi `sent_at` | Không làm sạch dữ liệu, không tự gán tenant |
| AWS IoT Core | Xác thực gateway bằng X.509; IoT Policy giới hạn topic theo farm; Rule gắn metadata và chuyển vào MSK; error action ghi S3 | Không lưu trữ, không biến đổi nghiệp vụ |
| Amazon MSK | Bộ đệm bền, phân vùng theo key, giữ thứ tự theo `block_id`/`farm_id`; retention ngắn | Không phải storage dài hạn hay ranh giới bảo mật tenant |
| Spark S1/S2/B1 | Bronze/Silver/Gold, chất lượng dữ liệu, loại trùng, tổng hợp, phân tích nông học | Không phục vụ truy vấn trực tiếp cho người dùng |
| S3 + Delta Lake | Nguồn sự thật cho dữ liệu phân tích; ACID, time travel, xử lý lại từ Bronze | Không phục vụ trạng thái realtime độ trễ thấp |
| Reference data | Registry farm/block/thiết bị, giống, quy trình | Không do thiết bị cung cấp |
| Query CLI (AI agent: chỉ thiết kế) | Đọc Gold và tham chiếu qua tool có tham số, tenant cố định | Không chạy SQL tự do, không có credential ghi |

## 4. Cách ly tenant

Tenant được bảo vệ ở ba tầng, không dựa vào Kafka partition hay S3 prefix:

1. **Tiếp nhận:** mỗi farm là một IoT thing có chứng chỉ riêng; IoT Policy chỉ cho publish vào `agristream/{farm_id}/*` của chính farm đó. Rule gắn `ingest_client_id` để truy vết nguồn.
2. **Xử lý:** payload không chứa `tenant_id`; S2 suy ra tenant từ registry và đưa bản ghi không khớp registry vào Quarantine.
3. **Khai thác:** lớp query/agent nhận tenant khi khởi tạo, kiểm tra `block_id` thuộc tenant trước khi đọc, trả `forbidden` nếu không.

Dùng chung hạ tầng cho mọi tenant theo [ADR-0003](adr/0003-shared-streaming-infrastructure.md).

## 5. Storage và recovery

- Mỗi bảng Delta có **đúng một writer** (S1 → Bronze, S2 → Silver/Quarantine, B1 → Gold) để tránh cần LogStore có khóa ngoài trên S3.
- S2 ghi Silver idempotent theo `batch_id` để micro-batch chạy lại không tạo bản trùng.
- Checkpoint của S1/S2 đặt trên S3 cạnh bảng, ổn định theo tên query. Không xóa checkpoint để “làm sạch” khi chưa xác định dữ liệu cần giữ.
- Mất EC2 không mất dữ liệu: S3 giữ toàn bộ bảng và checkpoint; MSK giữ message trong khoảng retention. Khởi động lại Spark sẽ tiếp tục từ checkpoint.
- Xử lý lại dài hạn đi từ Bronze, không phụ thuộc retention của MSK.

## 6. Bảo mật và vận hành

- Không có access key dài hạn trên EC2: Spark dùng instance role cho S3 và IAM auth cho MSK.
- IoT Core vào MSK bằng SASL/SCRAM; secret `AmazonMSK_*` mã hóa bằng KMS customer-managed key.
- MSK và EC2 không mở ra Internet; EC2 quản trị qua Session Manager.
- **Cách triển khai:** dựng thử thủ công trên AWS Console để kiểm chứng cấu hình (pilot), ghi lại từng thiết lập, sau đó mã hóa bằng Terraform. Tài nguyên tốn phí theo giờ (MSK, EC2) được tạo khi chạy thí nghiệm và hủy sau đó; S3, IoT things, KMS, secret được giữ lại.

Quyết định liên quan: [ADR-0001](adr/0001-use-amazon-s3.md) (S3), [ADR-0002](adr/0002-use-delta-lake.md) (Delta Lake), [ADR-0003](adr/0003-shared-streaming-infrastructure.md) (hạ tầng dùng chung), [ADR-0005](adr/0005-cloud-streaming-iot-core-msk.md) (IoT Core + MSK), [ADR-0006](adr/0006-reduce-application-layer.md) (giản lược lớp ứng dụng).

## 7. Giới hạn

- Spark chạy trên **một EC2**: không autoscaling, không HA cho tầng xử lý.
- MSK 2 broker là cấu hình nhỏ cho thí nghiệm, không phải cấu hình production.
- Dữ liệu là mô phỏng; ngưỡng nông học là giả định có nguồn tham khảo, chưa hiệu chỉnh thực địa.
- Không có giao diện người dùng cuối, không có xác thực người dùng trong P0.
