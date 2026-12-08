# Testing

## Test layers

| Layer | Nội dung | Mục tiêu |
|---|---|---|
| Contract | JSON Schema, OpenAPI, sample JSONL | Message/interface đúng contract |
| Unit | Generator và DataFrame transforms | Logic deterministic |
| Integration | Kafka + Spark local | Đọc/ghi và checkpoint |
| End-to-end | Replay → Bronze → Silver → Gold | Đối soát toàn pipeline |
| Agronomic (P0-13) | `crop_stage`, cảnh báo `drought_at_flowering`/`waterlogging` so với kịch bản ground truth | Không bỏ sót, không cảnh báo giả, chạy lại không trùng (E8) |
| Agent (P0-14) | Chỉ đặc tả phương pháp trong research/04; không chạy trong đồ án chuyên ngành | (E9 khi có nguyên mẫu) |
| Evaluation | Local baseline vs IoT Core → MSK → Spark EC2 → S3 Delta | Latency, throughput, lag, recovery, file count, cost (E1–E7 trong [scope](scope.md)) |

## S1/S2/B1 correctness

- S1 giữ nguyên payload hợp lệ, malformed payload, duplicate và Kafka metadata.
- S2 kiểm tra JSON, mandatory IDs, schema version, event timestamp, trusted farm/tenant, timestamp offsets, quality flags và duplicate event IDs.
- Measurement invalid/null vẫn được giữ ở Silver nhưng bị loại khỏi numeric aggregate phù hợp; structural errors vào Quarantine.
- B1 kiểm tra hourly window, soil average/min/max, valid/invalid counts, completeness, weather sum và missing-weather semantics.
- Soil và weather được aggregate riêng trước join; farm/block/tenant là grouping keys để ngăn cross-tenant mixing.
- Chạy B1 hai lần phải cho cùng kết quả, không thêm duplicate Gold rows; late Silver record phải xuất hiện sau lần recompute kế tiếp.

## Reconciliation

Với một replay đã chốt seed, đối soát số message input với Bronze theo topic/partition/offset. So sánh Silver sau dedup với expected IDs, kiểm tra quarantine count/quality flags và so sánh Gold với expected hourly fixtures. Không đánh đồng `rain_mm = 0` với không có weather data.

## Existing local regression test

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/run_tests.py
docker compose -f infra/docker-compose.yml --env-file .env exec spark `
  /opt/spark/bin/spark-submit services/spark-jobs/tests/test_agronomy.py
```

`test_agronomy.py` (P0-13, E8) kiểm tra `crop_stage` ở các mốc biên, quy tắc đợt cảnh báo (số giờ liên tiếp, giờ thiếu dữ liệu ngắt đợt, mỗi đợt một cảnh báo), kịch bản `agronomic-alerts` khớp expected, chạy lại cho cùng `alert_id`, và kịch bản `normal` không có cảnh báo giả.

Test hiện có kiểm tra malformed JSON, duplicate IDs, invalid soil measurement, tenant isolation và rainfall không bị nhân sau join. Test không xóa hay ghi đè lakehouse outputs.

## Reset dữ liệu local sau một lần chạy

Dừng các terminal đang chạy generator và Spark query trước khi cleanup. Các lệnh dưới đây chỉ dành cho môi trường local/test.

### Xóa toàn bộ message Kafka và tạo lại topics

Cách này xóa named volume `kafka-data`, bao gồm message, offsets và metadata topics:

```powershell
docker compose -f infra/docker-compose.yml --env-file .env down -v
docker compose -f infra/docker-compose.yml --env-file .env up -d --build kafka kafka-init kafka-ui spark
```

Nếu chỉ muốn xóa topics mà không xóa volume, giữ Kafka đang chạy rồi thực hiện:

```powershell
$topics = @("soil-readings", "weather-readings", "farm-activities", "block-metrics", "alerts")
foreach ($topic in $topics) {
  docker compose -f infra/docker-compose.yml --env-file .env exec kafka `
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 `
    --delete --topic $topic
}
docker compose -f infra/docker-compose.yml --env-file .env run --rm kafka-init
```

### Xóa output và checkpoint Spark trên máy local

Xóa các thư mục output đã dùng trong smoke test hoặc local regression:

```powershell
$sparkRoots = @("data/lakehouse-local-delta", "data/lakehouse-delta-smoke", "data/lakehouse-local", "data/lakehouse-local-smoke")
foreach ($root in $sparkRoots) {
  if (Test-Path -LiteralPath $root) {
    Remove-Item -LiteralPath $root -Recurse -Force
  }
}
```

Không xóa `data/reference/` hoặc các file input/schema của repository. Nếu chạy với `--storage-root` khác, chỉ thêm đúng thư mục generated tương ứng vào `$sparkRoots`.

### Kiểm tra sau cleanup

```powershell
docker compose -f infra/docker-compose.yml --env-file .env exec kafka `
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
Get-ChildItem data -Directory | Select-Object Name
git status --short
```

Sau khi reset, chạy lại S1 với `--starting-offsets earliest`; nếu checkpoint cũ còn tồn tại, Spark có thể tiếp tục từ offset đã lưu thay vì đọc lại từ đầu.

## Recovery and performance

Thử restart S1/S2 giữa replay, kiểm tra checkpoint không mất logical records hoặc tạo duplicates trong phạm vi watermark policy. Đo processing latency theo giờ thật `sent_at → output`, tách khỏi event-time freshness của replay tăng tốc.

Với local-vs-S3 evaluation, giữ nguyên seed, input, Spark config và compute khi có thể; ghi lại Spark/Delta version, CPU/RAM, region, trigger, batch size, runtime, bytes, object/file count, average file size và request/transfer cost estimate. Kết quả không được suy diễn thành compute autoscaling hoặc HA.

Reference fixtures và agronomic assumptions nằm trong [docs/refer/](refer/) và [data/reference/](../data/reference/); phân biệt rõ fact từ tài liệu với scenario do simulator đặt ra.
