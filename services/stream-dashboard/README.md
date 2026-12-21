# Streaming dashboard

> **Đã được thay bằng dashboard web** ([services/web-api](../web-api/README.md), [ADR-0008](../../docs/adr/0008-web-dashboard-streaming.md)). Service `stream-dashboard` đã bỏ khỏi `infra/docker-compose.yml`; code giữ lại để tham khảo.

Dashboard vận hành cho nhóm nghiên cứu. Chọn **Farm 1** (HTX mè Tháp Mười, `DT-TMU-01`) hoặc **Farm 2** (Tổ hợp tác mè Cao Lãnh, `DT-CLA-02`) ở đầu trang; mọi số liệu bên dưới là của trang trại đang chọn. Dashboard đọc trực tiếp các bảng Delta trên S3 (hoặc local), hiển thị bằng thẻ số liệu (không dùng biểu đồ) và tự làm mới vài giây một lần, nên các con số đổi theo từng micro-batch khi pipeline đang chạy.

Đây là viewer chỉ đọc (P1 trong [scope](../../docs/scope.md#5-p1--chỉ-làm-sau-khi-p0-ổn-định)), không phải giao diện cho chủ trang trại. Bộ chọn trang trại chỉ là bộ lọc hiển thị, **không phải cơ chế phân quyền tenant**. Không mở dashboard ra Internet: chạy trên máy local, hoặc trên EC2 và truy cập qua Session Manager port forwarding.

## Dashboard hiển thị gì

| Phần | Số liệu | Nguồn | Cập nhật |
|---|---|---|---|
| Thông tin trang trại | Tên, huyện/tỉnh, số ô và diện tích, số ô có cảm biến đang gửi, trạm thời tiết, lần đo mới nhất. Trạng thái: **Ổn định / Cần theo dõi / Có rủi ro** | Dữ liệu tham chiếu, Silver, Gold `block_alerts` | Theo micro-batch của S2 |
| Thời tiết tại trạm | Nhiệt độ, độ ẩm không khí, mưa lần đo gần nhất, gió, bức xạ (kèm thay đổi so với lần đo trước), tổng mưa trong khoảng event time đã chọn | Silver `weather_readings` | Theo micro-batch của S2 |
| Cảm biến đất theo ô | Mỗi ô một thẻ: độ ẩm, nhiệt độ đất, EC, pin, RSSI (kèm thay đổi so với lần đo trước); giống, ngày gieo, giai đoạn sinh trưởng, ngày sau gieo; trạng thái độ ẩm so với ngưỡng héo / hạn / đồng ruộng / úng | Silver `soil_readings`, dữ liệu tham chiếu | Theo micro-batch của S2 |
| Luồng dữ liệu | Số sự kiện 60 giây và N phút qua (theo topic); độ trễ p50 / p95 từng chặng Generator → IoT Core → Kafka (MSK) → Bronze; phiên bản Delta của Bronze và Silver | Bronze (`sent_at`, `iot_received_at_ms`, `kafka_timestamp`, `ingested_at`) | Theo micro-batch của S1 |
| Chất lượng dữ liệu và nguồn gửi | Số bản ghi Silver, số bị đưa vào Quarantine (kèm lý do, gồm `ingest_client_mismatch`), số đo bị gắn cờ, tỷ lệ đi qua IoT Core, gateway đã xác thực | Silver, Quarantine | Theo micro-batch của S2 |
| Tổng hợp theo giờ (Gold) | Số giờ đã tổng hợp, tổng mưa, nhiệt độ không khí TB, số giờ-ô thiếu mẫu; mỗi ô: độ ẩm TB và thấp nhất–cao nhất của giờ gần nhất, nhiệt độ đất TB, mưa trong giờ, độ đủ mẫu, độ ẩm TB cả khoảng | Gold `block_hourly_metrics` | Khi chạy B1 (batch) |
| Cảnh báo nông học | Tổng số, số nghiêm trọng, số cảnh báo thường; 6 cảnh báo mới nhất | Gold `block_alerts` | Khi chạy B1 (batch) |
| Hoạt động canh tác | 6 hoạt động mới nhất, kèm chi tiết (ví dụ lượng nước tưới) | Silver `farm_activities` | Theo micro-batch của S2 |

Ghi chú:

- Ngưỡng độ ẩm giống B1 (`services/spark-jobs/agronomy.py`): hạn = héo + 50% × (đồng ruộng − héo), úng = đồng ruộng + 10 điểm %. Nhờ vậy trạng thái ô trên dashboard khớp với cảnh báo trong Gold.
- Các khoảng "N giờ" tính theo **event time**, tính từ số đo mới nhất của trang trại (dữ liệu mô phỏng thuộc vụ Đông Xuân 2025–2026). Các khoảng "N phút qua" tính theo **giờ thực**, dựa trên thời điểm S1 ghi vào Bronze.
- Dòng **Đang nhận dữ liệu / Không có dữ liệu mới** ở đầu trang cho biết luồng có đang chạy không (dựa trên lần cuối S1 ghi dữ liệu của trang trại, ngưỡng 2 phút). Màn hình tự làm mới, nhưng số liệu chỉ đổi khi Generator đang gửi và S1, S2 chạy liên tục; nếu chạy S1/S2 với `--available-now` thì chúng dừng sau khi xử lý xong và dashboard đứng yên.
- Mỗi lần làm mới, dashboard chỉ đọc các commit Delta mới (`update_incremental`) và cache dữ liệu theo phiên bản bảng, nên khi không có dữ liệu mới thì lần làm mới gần như không tốn thời gian. Hiệu ứng làm mờ mặc định của Streamlit trong lúc chạy lại được tắt để trang không nhấp nháy.
- Bronze không có cột `farm_id`; dashboard xác định trang trại của mỗi sự kiện từ `farm_id` hoặc `block_id` trong payload (hoặc từ Kafka key).
- Các mốc độ trễ đến từ nhiều đồng hồ khác nhau; giá trị âm nhỏ là do lệch đồng hồ. Chặng Kafka → Bronze gồm cả thời gian chờ trigger của S1. Chặng Generator → IoT Core chỉ có số liệu khi gửi qua MQTT.

## Chạy bằng Docker Compose

Dashboard đọc `LAKEHOUSE_BUCKET`, `LAKEHOUSE_PREFIX`, `AWS_REGION` và access key trong `.env`, giống Spark. Policy `iam-policy-dev.json` đã đủ quyền đọc.

```powershell
docker compose -f infra/docker-compose.yml --env-file .env up -d --build stream-dashboard
```

Mở `http://localhost:8501`. Thanh bên (mũi tên ở góc trái) có các tùy chọn: nguồn dữ liệu, chu kỳ làm mới, khoảng event time, khoảng thời gian thực. Có thể đặt sẵn trong `.env`:

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `DASHBOARD_STORAGE_ROOT` | `s3` | `s3` = `s3://$LAKEHOUSE_BUCKET/$LAKEHOUSE_PREFIX`; `s3://<bucket>/<prefix>` cho một prefix khác (ví dụ của một lần thí nghiệm); `data/lakehouse-local-delta` cho lakehouse local (Compose mount `data/` chỉ đọc) |
| `DASHBOARD_REFRESH_SECONDS` | `5` | Chu kỳ tự làm mới |
| `DASHBOARD_FARMS` | `DT-TMU-01,DT-CLA-02` | Các trang trại trong bộ chọn, theo thứ tự Farm 1, Farm 2 |

## Chạy không cần Docker

```powershell
& ".venv\Scripts\python.exe" -m pip install -r services/stream-dashboard/requirements.txt
& ".venv\Scripts\python.exe" -m streamlit run services/stream-dashboard/app.py
```

App tự đọc `.env` ở thư mục gốc repo (không ghi đè biến môi trường đã có).

## Chạy trên EC2

Trên EC2, để trống access key; `deltalake` tự dùng instance role. Không mở cổng 8501 trong security group, mà chuyển cổng qua Session Manager:

```powershell
aws ssm start-session --target <instance-id> `
  --document-name AWS-StartPortForwardingSession `
  --parameters "portNumber=8501,localPortNumber=8501"
```

Sau đó mở `http://localhost:8501` trên máy mình.

## Kịch bản demo tính streaming

1. Mở dashboard, bật **Tự động làm mới** (mặc định 5 giây), chọn Farm 1.
2. Chạy S1 và S2 **không** có `--available-now`, để chúng chạy liên tục.
3. Chạy Generator với nhiều tick và gửi chậm, ví dụ mỗi 5 giây một mốc đo 15 phút:

   ```powershell
   & ".venv\Scripts\python.exe" services/replayer/generator.py `
     --bootstrap-server 127.0.0.1:9092 --ticks 288 `
     --event-interval-seconds 900 --send-interval-seconds 5 --speed 1 --seed 7
   ```

   Với luồng cloud, dùng chế độ MQTT của Generator để dữ liệu đi qua IoT Core → MSK.

4. Quan sát: "Số đo mới nhất" tiến lên 15 phút event time sau mỗi lần gửi; số đo đất và thời tiết đổi, kèm mức thay đổi so với lần đo trước; số sự kiện 60 giây qua và phiên bản Delta tăng sau mỗi micro-batch. Chuyển sang Farm 2 để thấy trang trại thứ hai cũng nhận dữ liệu song song.
5. Chạy B1, xem phần Gold và cảnh báo của từng trang trại cập nhật (phiên bản Delta của Gold tăng).
6. Thử dừng S1 vài phút rồi chạy lại: "Sự kiện 60 giây qua" về 0 trong lúc dừng, sau đó tăng vọt khi backlog được xử lý, và số bản ghi Silver không bị trùng. Đây là minh họa cho E4.
