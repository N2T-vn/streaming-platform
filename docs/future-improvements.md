# Future improvements

Tài liệu này là nơi duy nhất mô tả Phase 2; các mục sau chưa phải cam kết Phase 1. Mọi thay đổi kiến trúc lớn cần ADR mới và dựa trên số liệu thí nghiệm Phase 1.

## Truyền dẫn và xử lý

- Thiết bị/gateway IoT thật, fleet provisioning tự động, cập nhật firmware; giữ nguyên event schema nếu có thể.
- Mở rộng MSK (thêm broker/partition, tiered storage) hoặc so sánh với Kafka tự quản trên cùng workload.
- Managed Spark (EMR/EMR Serverless) hoặc Spark trên Kubernetes thay cho một EC2; autoscaling theo consumer lag.
- Nhánh cảnh báo streaming độ trễ thấp nếu yêu cầu cảnh báo xuống mức giây.
- Kiểm thử lỗi multi-AZ có hệ thống cho MSK.

## Lưu trữ và truy vấn

- Delta maintenance tự động (OPTIMIZE, VACUUM, retention theo tenant).
- Catalog và query service (Glue/Athena) — có thể cần cân nhắc lại Iceberg ([ADR-0002](adr/0002-use-delta-lake.md)).
- Serving layer độ trễ thấp cho trạng thái mới nhất nếu có ứng dụng người dùng cuối.

## Phân tích và AI

- Dữ liệu thời tiết bên ngoài, viễn thám (NDVI), ảnh sâu bệnh.
- Dự báo water stress, năng suất khi có dữ liệu nhiều vụ thực tế; hiệu chỉnh ngưỡng nông học bằng dữ liệu thực địa.
- AI agent phát hiện bất thường trên luồng, gợi ý hành động có người duyệt; dịch vụ LLM trên cloud (ví dụ Amazon Bedrock).

## Ứng dụng

- Website/ứng dụng cho chủ trang trại, xác thực người dùng, quản lý thiết bị tự phục vụ, kênh thông báo.
