# Web dashboard (backend + frontend)

Dashboard vận hành của AgriStream, thay cho `services/stream-dashboard` (Streamlit). Quyết định: [ADR-0008](../../docs/adr/0008-web-dashboard-streaming.md).

- **Backend** (`services/web-api`, FastAPI): một Kafka consumer đọc 3 topic đầu vào và **đẩy** mỗi bản tin mới xuống trình duyệt bằng Server-Sent Events; đồng thời đọc Bronze/Silver/Gold trên lakehouse (S3 hoặc thư mục local) cho phần phân tích.
- **Frontend** (`services/dashboard/public`, HTML/CSS/JS thuần): không cần build, backend phục vụ luôn.

```text
MSK / Kafka ──(consumer group riêng, đọc từ offset mới nhất)──▶ backend ──SSE /api/stream──▶ trình duyệt (cập nhật tức thì)
Delta trên S3 (Bronze, Silver, Gold) ──đọc commit mới──────────▶ backend ──REST /api/…─────▶ trình duyệt (khi mở trang, khi Gold đổi)
```

Backend **chỉ đọc**: không ghi Kafka, không ghi Delta. Consumer của backend dùng group `agristream-web-<hostname>` và không commit offset, nên không ảnh hưởng S1.

## Dashboard hiển thị gì

| Phần | Nguồn | Cập nhật |
|---|---|---|
| Dữ liệu trực tiếp: thời tiết, thẻ từng ô (độ ẩm so với ngưỡng héo/hạn/úng, giai đoạn sinh trưởng, đồ thị các lần đo gần nhất), bản tin vừa tới, độ trễ gửi → dashboard | Kafka (topic đầu vào) | **Đẩy** ngay khi bản tin tới |
| Tổng hợp theo giờ (đồ thị độ ẩm TB theo ô, bảng giờ gần nhất) | Gold `block_hourly_metrics` | Kiểm tra mỗi 30 giây, chỉ vẽ lại khi B1 ghi phiên bản Delta mới |
| Cảnh báo nông học, hoạt động canh tác | Gold `block_alerts`, Silver `farm_activities` | Như trên |
| Luồng dữ liệu và chất lượng: số sự kiện vào Bronze, độ trễ từng chặng p50/p95, Quarantine, số đo gắn cờ, gateway đã xác thực, phiên bản các bảng Delta | Bronze, Silver, Quarantine | 20 giây một lần |
| **Thông tin chung** (nút cạnh Farm 1 / Farm 2): quy mô, tiến độ mùa vụ, cơ cấu giống, dự kiến thu hoạch, tỷ lệ diện tích có rủi ro hạn/úng, cảnh báo 7 ngày, thời tiết vùng, bảng theo huyện; chọn được ngày | Gold `region_daily` (job Spark B2) | 60 giây một lần |

Quy ước:

- **Dữ liệu trực tiếp là dữ liệu thô**, chưa qua S2: backend chỉ loại trùng theo `event_id` (QoS 1 có thể gửi hai lần) và gắn cờ giá trị ngoài khoảng của data contract. Lakehouse vẫn là nguồn đúng.
- Một số đo chỉ được coi là "trực tiếp" trong `WEB_LIVE_WINDOW_SECONDS` (mặc định 30 phút) kể từ lúc tới. Khi pipeline dừng lâu hơn, phần trực tiếp hiện "Chưa có dữ liệu trực tiếp"; khi pipeline chạy lại, số đo hiện ra mà không cần tải lại trang.
- Khi trang mở (hoặc backend vừa khởi động) mà luồng chưa giao bản tin nào của một ô, backend lấy bản ghi Silver mới nhất **do S1 nhận trong cửa sổ đó** (thẻ ghi "từ Silver").
- Ngưỡng độ ẩm giống B1 (`services/spark-jobs/agronomy.py`): hạn = héo + 50% × (đồng ruộng − héo), úng = đồng ruộng + 10 điểm %.

## Trang "Thông tin chung"

Mô phỏng phần công khai cho người dân và cơ quan nhà nước: chỉ số liệu tổng hợp của **mọi trang trại đã đăng ký** (`data/reference/farms.json`), không có tên, vị trí, số đo từng ô hay nhật ký canh tác.

Số liệu do **job Spark B2** ([b2_region_daily.py](../spark-jobs/b2_region_daily.py)) tính từ Gold và ghi vào bảng Delta `gold/region_daily`, mỗi ngày một dòng. Backend chỉ đọc bảng này trên S3 bằng `deltalake` (không có cơ sở dữ liệu riêng) và chuyển thành JSON cho trang. Quy tắc công bố được áp dụng **trước khi ghi** ([region_rules.py](../spark-jobs/region_rules.py)); con số bị ẩn được lưu là NULL kèm lý do:

- một con số chỉ hiện khi có ít nhất `REGION_MIN_FARMS` trang trại góp vào (tham số của B2, mặc định 3);
- ẩn khi một trang trại chiếm hơn 70 % diện tích của nhóm;
- theo ngày, làm tròn: diện tích 0,5 ha, tỷ lệ 5 %, nhiệt độ 0,5 °C, mưa 1 mm.

Với dữ liệu mẫu, generator chỉ gửi cảm biến cho 2 trang trại, nên ở ngưỡng 3 các chỉ số từ cảm biến (rủi ro, cảnh báo, thời tiết) hiện "Ẩn"; khi demo đặt `REGION_MIN_FARMS=2` trong `.env` (Terraform đặt sẵn 2). Mỗi huyện hiện chỉ có một trang trại nên bảng theo huyện luôn bị ẩn — đúng như quy tắc.

Chưa có bảng (B2 chưa chạy) thì trang hiện "Chưa có bảng gold/region_daily". Vì bảng không chứa định danh trang trại, một API công khai sau này có thể dùng IAM role chỉ đọc được `gold/region_daily`.

## API

| Route | Trả về |
|---|---|
| `GET /api/health` | Lakehouse đang đọc, trạng thái Kafka consumer, bộ đếm |
| `GET /api/farms` | Trang trại, ô, ngưỡng từ `data/reference/` |
| `GET /api/farms/{farm_id}/live` | Số đo hiện tại của từng ô và trạm, bản tin gần nhất |
| `GET /api/farms/{farm_id}/analytics` | Gold theo giờ, cảnh báo, hoạt động |
| `GET /api/farms/{farm_id}/pipeline` | Bronze theo thời gian thực, độ trễ từng chặng, chất lượng dữ liệu, phiên bản Delta |
| `GET /api/stream?farm_id=…` | SSE: sự kiện `reading` cho mỗi bản tin mới, `status` mỗi 15 giây |
| `GET /api/region?day=YYYY-MM-DD` | Một ngày của `gold/region_daily` (mặc định ngày mới nhất) và danh sách ngày có số liệu |

## Cấu hình

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `WEB_STORAGE_ROOT` | `DASHBOARD_STORAGE_ROOT`, rồi `s3` | `s3` = `s3://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX`; `s3://bucket/prefix`; hoặc thư mục local |
| `WEB_FARMS` | `DT-TMU-01,DT-CLA-02` | Trang trại trong bộ chọn |
| `KAFKA_BOOTSTRAP_SERVERS` | Compose: `MSK_BOOTSTRAP_SERVERS` hoặc `kafka:29092` | Broker; với MSK dùng chuỗi IAM (cổng 9098) |
| `KAFKA_AUTH` | `none` | `none` (Kafka local), `iam` (MSK bằng instance role), `scram` |
| `WEB_KAFKA_ENABLED` | `true` | `false` để chỉ chạy phần lakehouse |
| `WEB_LIVE_WINDOW_SECONDS` | `1800` | Bao lâu một số đo còn được coi là trực tiếp |
| `WEB_PORT` | `8000` | Cổng trên máy chủ (Compose) |

## Chạy trên EC2 (cùng VPC với MSK)

Kafka consumer phải chạy trong VPC vì MSK không mở ra Internet. Instance role `agristream-spark-ec2` đã có `kafka-cluster:Connect`, `DescribeTopic`, `ReadData`, `DescribeGroup`, `AlterGroup` (`infra/aws/iam-policy-spark-ec2.json`) và security group của EC2 đã được `sg-msk` cho vào cổng 9098, nên không cần cấp thêm quyền.

```bash
# .env trên EC2: MSK_BOOTSTRAP_SERVERS=<chuỗi IAM :9098>, KAFKA_AUTH=iam, không đặt access key
docker compose -f infra/docker-compose.yml --env-file .env --profile dashboard up -d --build web
```

Trên máy mình (không mở cổng trong security group):

```powershell
aws ssm start-session --target <instance-id> `
  --document-name AWS-StartPortForwardingSession `
  --parameters "portNumber=8000,localPortNumber=8000"
```

Rồi mở `http://localhost:8000`.

## Chạy local

Với Kafka Docker của repo:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env --profile dashboard up -d --build web
```

Không dùng Docker:

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/web-api/requirements.txt
cd services/web-api
& "..\..\.venv\Scripts\python.exe" -m uvicorn app.main:app --port 8000
```

Từ laptop không với tới MSK: đặt `WEB_KAFKA_ENABLED=false` và `WEB_STORAGE_ROOT=s3://agristream-lakehouse-hcmut/<prefix>` để vẫn xem phần phân tích trên S3.

## Kiểm thử

```powershell
cd services/web-api
python -m pytest -q tests
```

`tests/fixture_lakehouse.py` tạo một lakehouse nhỏ (cùng bảng và cột với S1/S2/B1) để test API mà không cần S3 hay Kafka.

## Giới hạn

- Chưa có đăng nhập: bộ chọn trang trại chỉ là bộ lọc hiển thị, **không phải phân quyền tenant**. Không mở dashboard ra Internet.
- Một tiến trình, một worker: bộ đệm trực tiếp nằm trong RAM. Chạy nhiều instance cần chia sẻ qua Redis hoặc đọc topic đầu ra (xem [websocket.md](../../docs/api/websocket.md)).
- Độ trễ "gửi → dashboard" so đồng hồ của Generator với đồng hồ EC2; sai lệch nhỏ là do lệch đồng hồ.
