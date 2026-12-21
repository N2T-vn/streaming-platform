# Kết quả chạy trên AWS (14/12/2026)

Hai kiến trúc chạy lần lượt ở `ap-southeast-1` từ cùng code, chỉ khác broker: Apache Kafka trên EC2 (`kafka-ec2`) và Amazon MSK (`msk`). Mục tiêu: chứng minh pipeline chạy hết đường, không mất dữ liệu, dữ liệu không lan giữa các farm, và ước tính chi phí mỗi giờ. Dữ liệu thô: `results-kafka-ec2.zip`, `results-msk.zip` (không đưa vào git); ảnh: `images/`; report: `Specialized_project_report.zip` (mục 6).

## Đúng đắn và mất dữ liệu

| Kiến trúc | Kịch bản | Gửi / PUBACK / vào Kafka | Tới lakehouse | Mất không dấu vết | Sai kết quả S2 | Rule Failure (CW) |
|---|---|---|---|---|---|---|
| kafka-ec2 | smoke | 300 / 300 / 300 | 100 % | 0 | 0 | 0 |
| kafka-ec2 | security | 300 / 300 / 300 | 100 % | 0 | 0 | 0 |
| msk | smoke | 300 / 300 / 300 | 100 % | 0 | 0 | 0 |
| msk | security | 300 / 300 / 300 | 100 % | 0 | 0 | 0 |

## Cách ly farm (security)

Cả hai kiến trúc: publish sang topic của DT-CLA-02 bị từ chối (đóng kết nối), client ID lạ bị từ chối trước CONNACK, probe không xuất hiện ở bảng nào. Tin gửi từ gateway sai farm vào Quarantine `ingest_client_mismatch`: 34/34 (kafka-ec2), 20/20 (msk); tin còn lại vào Silver: 266/266 và 280/280.

## Độ trễ (p50 / p95, giây)

| Kiến trúc | Kịch bản | Gửi→IoT | IoT→Kafka | Kafka→Bronze | Gửi→Bronze | Xử lý xong sau (s) |
|---|---|---|---|---|---|---|
| kafka-ec2 | smoke | 0.005 / 0.008 | 0.025 / 0.069 | 8.9 / 24.5 | 8.9 / 24.5 | 121 |
| kafka-ec2 | security | 0.005 / 0.010 | 0.015 / 0.038 | 8.0 / 37.3 | 8.0 / 37.3 | 159 |
| msk | smoke | 0.005 / 0.009 | 0.023 / 0.036 | 10.3 / 23.5 | 10.3 / 23.5 | 137 |
| msk | security | 0.005 / 0.007 | 0.022 / 0.058 | 9.4 / 18.7 | 9.5 / 18.7 | 149 |

CPU tối đa: Spark EC2 (t3.large) 98.8–99.9 % ở mọi lần chạy; broker 2.0 % (Kafka EC2) và 6.8–17.6 % (MSK). Tầng xử lý (B1, S2) là phần cần nâng cấp trước, không phải broker.

## Chi phí (giá niêm yết on-demand, ước tính, không phải hóa đơn)

| | kafka-ec2 | msk |
|---|---|---|
| USD/giờ | 0.150 | 0.235 |
| USD/tháng nếu chạy 24/7 (730 h) | 109 | 172 |
| Tỷ trọng broker | 19 % | 51 % |

MSK: 2 × kafka.t3.small = 2 × 0.0578 USD/h (Price List API, ap-southeast-1). Lúc chạy `bench cost` của MSK báo broker "not found" do `cost.py` tìm sai thuộc tính; đã sửa (`usagetype` `APS1-Kafka.t3.small`, đơn vị `hours`). Không tính: IoT Core, S3, CloudWatch, truyền dữ liệu.

## Ghi chú về các lần chạy hỏng (giữ trong `~/failed-runs/` trên CloudShell, không đưa vào report)

- `bench_verify` đọc S3 bằng pyarrow bị giải nén gzip hai lần; delta-rs dùng key AWS rỗng do compose truyền `AWS_ACCESS_KEY_ID=""` → đã sửa (`compression=None`, bỏ biến rỗng, báo lỗi rõ khi không đọc được Bronze).
- `event_id` sinh cố định theo tên kịch bản nên chạy lại bị S2 coi là bản trùng (đúng thiết kế) → mỗi lần chạy dùng seed mới.
- MSK không còn nhận Kafka 3.6.0 cho broker standard → mặc định `3.9.x`.
- `aws-msk-iam-auth` 2.3.x cần Java 17 → image Spark đổi sang `apache/spark:3.5.3-java17-python3`.
