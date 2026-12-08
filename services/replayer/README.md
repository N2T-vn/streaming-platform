# replayer

**Phụ trách:** FullStack

Sinh hoặc đọc dataset rồi phát từng bản ghi theo trình tự thời gian, có hệ số tăng tốc, tới một trong hai đích (`--sink`):

- `kafka` (mặc định): ghi thẳng vào Kafka local, dùng cho phát triển, CI và baseline.
- `mqtt`: đóng vai gateway của từng trang trại, gửi MQTT/TLS tới AWS IoT Core (luồng cloud).

Generator ghi `sent_at` theo đồng hồ thực ngay trước khi gửi (Kafka hoặc MQTT). `send_time` chỉ điều khiển lịch phát, còn `measured_at`, `observed_at` và `performed_at` là thời gian sự kiện mô phỏng. Tái lập dữ liệu bằng `--seed`, `--start-at` và `--send-start-at`. Có thể dùng `--write-dir` cùng `--dry-run` để tạo fixture JSONL mà không cần Kafka.

## Gửi vào Amazon MSK (`--sink kafka --kafka-auth iam`)

MSK chỉ nằm trong VPC, nên Generator phải chạy **bên trong VPC**, ví dụ trên EC2 cùng máy với Spark. Laptop không kết nối thẳng tới MSK được. Trên EC2 dùng image Docker của Generator (service `generator` trong Compose, profile `tools`), xác thực IAM bằng instance role, không cần khóa hay mật khẩu:

```bash
# .env trên EC2: MSK_BOOTSTRAP_SERVERS=<chuỗi bootstrap IAM, cổng 9098>, KAFKA_AUTH=iam
docker compose -f infra/docker-compose.yml --env-file .env run --rm generator --create-topics --topics-only
docker compose -f infra/docker-compose.yml --env-file .env run --rm generator \
  --ticks 4 --seed 42 --start-at 2026-01-10T08:00:00+07:00 --send-interval-seconds 1 --speed 1
```

- `--create-topics` tạo các topic đầu vào còn thiếu (MSK tắt tự tạo topic), số partition lấy từ `TOPICS`, replication factor mặc định 2.
- `--kafka-auth scram` dùng SASL/SCRAM (cổng 9096), đọc `KAFKA_SASL_USERNAME` và `KAFKA_SASL_PASSWORD` từ biến môi trường; chỉ dùng khi không có IAM.
- Role của EC2 cần `kafka-cluster:Connect`, `DescribeTopic`, `WriteData` trên các topic đầu vào, cộng `CreateTopic` khi dùng `--create-topics`.

## Chế độ MQTT (`--sink mqtt`)

Mỗi trang trại là một gateway, tức một IoT thing có **tên trùng `farm_id`** và chứng chỉ X.509 riêng ([data-contract](../../docs/data-contract.md#mqtt-aws-iot-core)):

| Quy ước | Giá trị |
|---|---|
| Client ID | `farm_id` (trùng tên IoT thing), để IoT Policy dùng biến `${iot:Connection.Thing.ThingName}` |
| Topic | `agristream/{farm_id}/{stream}`, `stream` ∈ `soil-readings`, `weather-readings`, `farm-activities` |
| QoS | 1, chờ PUBACK cho từng message (mặc định tối đa 10 giây, `--mqtt-timeout`) |
| Payload | Giữ nguyên schema như chế độ Kafka, thêm `sent_at` |
| Kết nối | Một kết nối MQTT/TLS cổng 8883 cho mỗi trang trại |

**Chuẩn bị chứng chỉ.** Đặt file trong một thư mục **ngoài repo**, mặc định `~/.agristream/certs` (đổi bằng `--cert-dir` hoặc `IOT_CERT_DIR`). Đổi tên các file tải từ Console theo quy ước:

```text
~/.agristream/certs/
  AmazonRootCA1.pem
  DT-TMU-01.cert.pem       # từ ...-certificate.pem.crt
  DT-TMU-01.private.key    # từ ...-private.pem.key
  DT-CLA-02.cert.pem
  DT-CLA-02.private.key
```

Generator kiểm tra đủ file trước khi kết nối và báo rõ file nào còn thiếu.

**Chạy.** Cài thư viện (thêm `paho-mqtt`), lấy endpoint rồi phát dữ liệu:

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/replayer/requirements.txt
$endpoint = aws iot describe-endpoint --endpoint-type iot:Data-ATS --query endpointAddress --output text
& ".venv\Scripts\python.exe" services/replayer/generator.py --sink mqtt --iot-endpoint $endpoint `
  --ticks 4 --seed 42 --start-at 2026-01-10T08:00:00+07:00 --send-interval-seconds 2 --speed 1
```

Kiểm tra bằng **MQTT test client** trên Console (subscribe `agristream/#`). Mỗi dòng log in topic, client ID và `qos=1`; mỗi message chỉ được tính là đã gửi khi nhận PUBACK.

**Thử nghiệm E7 (publish sai trang trại).** `--client-farm` buộc mọi message dùng chứng chỉ và client ID của một trang trại, kể cả message của trang trại khác:

```powershell
& ".venv\Scripts\python.exe" services/replayer/generator.py --sink mqtt --iot-endpoint $endpoint `
  --client-farm DT-TMU-01 --ticks 1 --seed 42
```

Kết quả mong đợi: message vào `agristream/DT-TMU-01/...` thành công; message đầu tiên vào `agristream/DT-CLA-02/...` không có PUBACK vì IoT Core ngắt kết nối, Generator dừng với lỗi `was not acknowledged ... expected E7 result`, và CloudWatch Logs của IoT Core có bản ghi lỗi phân quyền.

## Kịch bản ground truth (`--scenario`)

| Kịch bản | Nội dung |
|---|---|
| `normal` (mặc định) | Đường cong độ ẩm ngày bình thường; dữ liệu giống hệt các phiên bản trước với cùng seed |
| `agronomic-alerts` | Tick 4–15: `DT-TMU-01-B01` giữ độ ẩm ~22% (khô hạn khi đang ra hoa), `DT-CLA-02-B02` giữ ~52% (úng). Cần `--ticks >= 16` và `--start-at` trong vụ |

Kịch bản chỉ thay mức độ ẩm của ô bị chọn, vẫn dùng cùng chuỗi số ngẫu nhiên, nên mọi giá trị khác giống kịch bản `normal`. Khi có `--write-dir`, Generator ghi thêm `ground-truth.json` mô tả bất thường đã chèn.

```powershell
python services/replayer/generator.py --dry-run --scenario agronomic-alerts --ticks 16 --seed 42 `
  --start-at 2026-01-10T08:00:00+07:00 --send-start-at 2026-01-10T08:00:00+07:00 --write-dir data/scenarios/agronomic-alerts
```

Kết quả B1 mong đợi: [tests/expected/scenario-agronomic-alerts-seed-42.json](../../tests/expected/scenario-agronomic-alerts-seed-42.json).

Yêu cầu trước khi tích hợp: xem [CONTRIBUTING.md](../../CONTRIBUTING.md).
