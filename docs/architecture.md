# Kiến trúc hệ thống

> Phụ trách: Cloud/DevOps. Luồng dữ liệu chi tiết: [data-flow.md](data-flow.md). Tách dữ liệu khách hàng: [multi-tenancy.md](multi-tenancy.md). Quyết định kiến trúc: [adr/](adr/README.md).
>
> Cập nhật 2026-11-20: thêm PostgreSQL cho dữ liệu vận hành, `tenant_id` trong lakehouse, chatbot dùng công cụ có tham số thay vì SQL, tách luồng dữ liệu sang `data-flow.md`. Tài liệu mô tả **kiến trúc đã quyết định**; trạng thái triển khai xem [README gốc](../README.md#trạng-thái-triển-khai).

## 1. Nguyên tắc kiến trúc

1. **Hạ tầng dùng chung, dữ liệu gắn danh tính khách hàng.** Kafka, Spark, lakehouse và web dùng chung cho mọi khách hàng ([ADR-0003](adr/0003-shared-streaming-infrastructure.md)). `tenant_id` do nền tảng gắn, không do thiết bị hay người dùng tự khai.
2. **Mỗi loại dữ liệu một nơi lưu phù hợp.** Dữ liệu đang chảy ở Kafka; lịch sử phân tích ở Delta Lake trên S3; dữ liệu vận hành và trạng thái mới nhất ở PostgreSQL ([ADR-0004](adr/0004-operational-postgresql.md)).
3. **Lakehouse là nguồn sự thật cho lịch sử.** Có thể dựng lại Silver, Gold và trạng thái trong PostgreSQL từ Bronze.
4. **Kiểm tra quyền ở backend.** Dashboard và chatbot không truy cập trực tiếp Kafka, S3 hay PostgreSQL.
5. **Cấu hình qua biến môi trường.** Cùng một image chạy ở máy local và trên EC2.
6. **Một bảng Delta, một bên ghi** ([ADR-0002](adr/0002-use-delta-lake.md)).

## 2. Sơ đồ thành phần

```mermaid
flowchart LR
    subgraph SIM["Dữ liệu mô phỏng"]
        GEN["Generator<br/>(Python)"] --> DS[("Dataset JSONL<br/>+ scenarios.json")]
        DS --> REP["Replayer<br/>(Python)"]
    end

    subgraph DC["Docker Compose (local / EC2 demo)"]
        K[["Kafka (KRaft)<br/>topic đầu vào / đầu ra"]]
        SP["Spark Structured Streaming<br/>(PySpark)"]
        PG[("PostgreSQL<br/>dữ liệu vận hành")]
        BE["Backend API<br/>+ WebSocket"]
        AG["AI service<br/>(chatbot)"]
        QL["Query layer<br/>(DuckDB + Delta)"]
    end

    subgraph AWS["AWS"]
        S3[("Amazon S3<br/>Delta Lake: Bronze / Silver / Gold")]
    end

    UI["Dashboard<br/>(trình duyệt)"]
    LLM["LLM API<br/>(bên ngoài)"]

    REP -->|produce| K
    K -->|consume| SP
    SP -->|ghi Delta| S3
    SP -->|đọc sổ đăng ký thiết bị,<br/>ghi trạng thái mới nhất, cảnh báo| PG
    SP -->|block-metrics, alerts| K
    K -->|consume| BE
    BE <--> PG
    BE --> QL
    QL -->|đọc Delta| S3
    BE <-->|REST + WebSocket| UI
    BE <-->|câu hỏi + danh tính đã xác thực| AG
    AG -->|gọi công cụ qua backend| BE
    AG <--> LLM
```

AI service **không** có kết nối trực tiếp tới S3 hay PostgreSQL: mọi truy cập dữ liệu đi qua công cụ do backend thực thi với danh tính khách hàng đã xác thực ([multi-tenancy.md](multi-tenancy.md#7-chatbot)).

## 3. Phân tách dữ liệu

| Loại dữ liệu | Nơi lưu | Ví dụ | Thời gian giữ | Bên ghi |
| --- | --- | --- | --- | --- |
| Dữ liệu đang chảy (streaming) | Kafka | Số đo cảm biến, cảnh báo vừa sinh | 7 ngày | Replayer, Spark |
| Dữ liệu phân tích (analytical) | Delta Lake trên S3 | Bronze/Silver/Gold | Lâu dài | Chỉ Spark |
| Dữ liệu vận hành (operational) | PostgreSQL | Khách hàng, người dùng, trang trại, ô, thiết bị, cấu hình cảnh báo | Lâu dài | Backend |
| Trạng thái phục vụ (serving) | PostgreSQL | Số đo mới nhất mỗi ô, cảnh báo đang mở | Ghi đè liên tục | Spark |
| Trạng thái ứng dụng | PostgreSQL | Phiên chat, trạng thái xác nhận cảnh báo | Lâu dài | Backend |

Quy tắc: bảng trong PostgreSQL có **một nhóm bên ghi** rõ ràng (Spark hoặc backend, không cả hai), ghi ở cột `writer` trong [data-flow.md](data-flow.md#5-spark--trạng-thái-phục-vụ).

## 4. Trách nhiệm của từng thành phần

| Thành phần | Trách nhiệm | Không làm |
| --- | --- | --- |
| Generator | Sinh dataset và `scenarios.json` theo schema, có seed | Không gửi vào Kafka |
| Replayer | Phát dataset vào Kafka theo thời gian sự kiện, thêm `sent_at` | Không kiểm tra hay sửa dữ liệu |
| Kafka | Bộ đệm, phân phối, giữ thứ tự theo key | Không phải nơi lưu lâu dài; không phải ranh giới bảo mật |
| Spark | Ghi Bronze; gắn `tenant_id`, làm sạch (Silver); tổng hợp, cảnh báo (Gold); cập nhật trạng thái phục vụ | Không phục vụ truy vấn của người dùng |
| S3 + Delta Lake | Lưu lịch sử có transaction, phiên bản | Không phục vụ truy vấn độ trễ thấp |
| PostgreSQL | Metadata khách hàng, sổ đăng ký thiết bị, trạng thái mới nhất, trạng thái ứng dụng | Không lưu chuỗi thời gian lịch sử |
| Query layer (DuckDB) | Đọc Gold/Silver bằng giao thức Delta cho API lịch sử và công cụ chatbot | Không ghi |
| Backend | Xác thực, phân quyền, REST, WebSocket, thực thi công cụ chatbot | Không xử lý streaming |
| AI service | Hiểu câu hỏi, chọn công cụ, soạn câu trả lời | Không truy cập dữ liệu trực tiếp; không chọn `tenant_id` |
| Dashboard | Hiển thị, gửi câu hỏi | Không chứa logic phân quyền |

## 5. Lakehouse trên S3

### 5.1. Bucket và cấu trúc thư mục

Một bucket `sesame-lakehouse-<suffix>`, region `ap-southeast-1`.

```
s3://sesame-lakehouse-<suffix>/
└── <env>/                       # dev | dev-<tên> | ci/<run_id> | demo
    ├── bronze/{soil_readings, weather_readings, farm_activities}/
    ├── silver/{soil_readings, weather_readings, farm_activities, quarantine}/
    ├── gold/{block_metrics, daily_block_summary, alerts}/
    ├── reference/{varieties, protocol}/
    └── checkpoints/<query_name>/
```

Prefix theo môi trường chỉ để tránh ghi đè giữa môi trường; **không** phải ranh giới giữa khách hàng.

### 5.2. Bảng và phân vùng

| Bảng | Phân vùng | Ghi chú |
| --- | --- | --- |
| `bronze.*` | `ingest_date` | Chuỗi JSON gốc + metadata Kafka; **chưa có** `tenant_id` |
| `silver.soil_readings`, `silver.weather_readings` | `tenant_id`, `event_date` | Trường theo schema + `tenant_id`, `is_valid`, `invalid_reason` |
| `silver.farm_activities` | `tenant_id` | + `recording_delay_days` |
| `silver.quarantine` | `ingest_date` | Bản ghi từ thiết bị/ô không có trong sổ đăng ký |
| `gold.block_metrics` | `tenant_id`, `window_date` | Theo `block-metrics.v1.schema.json` + `tenant_id` |
| `gold.daily_block_summary` | `tenant_id` | Một dòng/ô/ngày |
| `gold.alerts` | `tenant_id` | Theo `alert.v1.schema.json` + `tenant_id` |

`tenant_id` là cột phân vùng đầu tiên ở Silver/Gold để truy vấn theo khách hàng đọc ít dữ liệu và để xóa dữ liệu của một khách hàng khi cần.

### 5.3. Quy tắc ghi Delta trên S3

- Mỗi bảng chỉ có một streaming query ghi; các query chạy chung một Spark application.
- Trigger mặc định 30 giây (Bronze) và 60 giây (Silver/Gold) để hạn chế số request S3 và file nhỏ.
- `OPTIMIZE` Silver/Gold sau mỗi lần replay dài; `VACUUM` giữ 7 ngày.
- Checkpoint ở `checkpoints/<query_name>/`; xóa checkpoint = xử lý lại từ đầu.

### 5.4. Bảo mật và chi phí

| Hạng mục | Thiết lập |
| --- | --- |
| Truy cập công khai | Block Public Access |
| Mã hóa | SSE-S3 |
| Danh tính | IAM user cho dev, OIDC role cho CI, instance role cho EC2 demo; quyền theo prefix môi trường |
| Ngân sách | AWS Budgets 20 USD/tháng |
| Dọn dữ liệu thử | Lifecycle xóa `ci/` sau 1 ngày |

Hạ tầng AWS được tạo bằng Terraform ([infra/aws/README.md](../infra/aws/README.md)).

## 6. Môi trường Docker local

| Service | Vai trò | Trạng thái trong `infra/docker-compose.yml` |
| --- | --- | --- |
| `kafka`, `kafka-init`, `kafka-ui` | Broker, tạo topic, giao diện | Đã có |
| `postgres` | Dữ liệu vận hành | Chưa có (Planned) |
| `spark` | Streaming jobs | Chưa có (Planned, xem [infra/spark/README.md](../infra/spark/README.md)) |
| `backend`, `agent`, `dashboard` | Ứng dụng | Chưa có (Planned) |
| `prometheus`, `grafana` | Giám sát (profile `monitoring`) | Chưa có (Optional) |

Các port chỉ mở trên `BIND_IP` (mặc định `127.0.0.1`). Spark trong container truy cập S3 qua internet bằng credential trong `.env`.

## 7. Demo trên EC2 (tùy chọn, cuối Phase 1)

Toàn bộ stack Docker Compose chạy trên **một** EC2 (ví dụ 4 vCPU, 16 GB RAM), dùng instance role để truy cập S3, chỉ mở port web qua security group. Đây là môi trường demo, không phải production: không có HA, không tự mở rộng. Chi tiết: [deployment.md](deployment.md).

## 8. Giới hạn kiến trúc

| Giới hạn | Hệ quả | Hướng xử lý (Phase 2) |
| --- | --- | --- |
| Kafka một broker, replication factor 1 | Mất broker = gián đoạn tiếp nhận | Nhiều broker hoặc dịch vụ managed khi có nhu cầu |
| Spark local mode, một application | Giới hạn thông lượng bởi một máy | Đo giới hạn trong Phase 1, quyết định dựa trên số liệu |
| Truy vấn lịch sử bằng DuckDB đọc trực tiếp S3 | Độ trễ truy vấn phụ thuộc mạng và số file | Đo trong Phase 1; cân nhắc lớp serving khác nếu không đạt |
| Tách khách hàng ở tầng ứng dụng, không ở tầng lưu trữ | Lỗi ở backend có thể gây rò rỉ | Kiểm thử tách dữ liệu bắt buộc; cân nhắc Row-Level Security PostgreSQL |
| Một khoảng thời gian mô phỏng duy nhất cho mọi khách hàng | Không mô phỏng được các vụ lệch nhau giữa khách hàng | Chấp nhận trong Phase 1 |
| Phụ thuộc LLM API bên ngoài | Chi phí và độ trễ ngoài tầm kiểm soát | Giới hạn số lượt gọi; ghi log để đánh giá |
