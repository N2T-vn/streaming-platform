# Testing

## Test layers

| Layer | Nội dung | Mục tiêu |
|---|---|---|
| Contract | JSON Schema, OpenAPI, sample JSONL | Message/interface đúng contract |
| Unit | Generator và DataFrame transforms | Logic deterministic |
| Integration | Kafka + Spark local | Đọc/ghi và checkpoint |
| End-to-end | Replay → Bronze → Silver → Gold | Đối soát toàn pipeline |
| Evaluation | Local Parquet vs S3 Delta | Runtime, file count, latency, cost estimate |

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
```

Test hiện có kiểm tra malformed JSON, duplicate IDs, invalid soil measurement, tenant isolation và rainfall không bị nhân sau join. Test không xóa hay ghi đè lakehouse outputs.

## Recovery and performance

Thử restart S1/S2 giữa replay, kiểm tra checkpoint không mất logical records hoặc tạo duplicates trong phạm vi watermark policy. Đo processing latency theo giờ thật `sent_at → output`, tách khỏi event-time freshness của replay tăng tốc.

Với local-vs-S3 evaluation, giữ nguyên seed, input, Spark config và compute khi có thể; ghi lại Spark/Delta version, CPU/RAM, region, trigger, batch size, runtime, bytes, object/file count, average file size và request/transfer cost estimate. Kết quả không được suy diễn thành compute autoscaling hoặc HA.

Reference fixtures và agronomic assumptions nằm trong [docs/refer/](refer/) và [data/reference/](../data/reference/); phân biệt rõ fact từ tài liệu với scenario do simulator đặt ra.
