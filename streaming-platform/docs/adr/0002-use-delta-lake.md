# ADR-0002: Delta Lake là định dạng bảng duy nhất của lakehouse

- **Trạng thái:** Accepted
- **Ngày:** 2026-11-18
- **Người đề xuất:** Cloud/DevOps

## Bối cảnh

Spark streaming ghi liên tục vào S3 trong khi backend và chatbot đọc. File Parquet thuần không có transaction: bên đọc có thể thấy dữ liệu ghi dở, không kiểm soát được schema, và số file nhỏ tăng nhanh. Cần một định dạng bảng mở (table format) trên S3.

## Quyết định

Mọi bảng Bronze, Silver, Gold dùng **Delta Lake**. Không dùng song song định dạng bảng khác. Mỗi bảng chỉ có **một** streaming query ghi.

## Lý do

- ACID trên object storage: bên đọc chỉ thấy commit đã hoàn tất.
- Tích hợp trực tiếp với Spark Structured Streaming (source và sink), không cần catalog riêng ở Phase 1.
- DuckDB đọc được Delta (`delta_scan`) để làm query layer nhẹ cho backend.
- Có sẵn `OPTIMIZE`, `VACUUM`, time travel.

## Hệ quả

- **Tích cực:** đọc nhất quán; xử lý lại từ Bronze dễ dàng; một kiểu bảng cho cả nhóm học và vận hành.
- **Tiêu cực:**
  - Ghi đồng thời từ nhiều Spark driver vào cùng một bảng trên S3 cần cơ chế khóa ngoài (LogStore dùng DynamoDB). Phase 1 tránh bằng quy tắc một bảng một bên ghi; quy tắc này giới hạn cách tổ chức job.
  - Phiên bản Spark, `delta-spark` và extension `delta` của DuckDB phải tương thích nhau; nâng cấp cần kiểm tra.
  - Bên đọc **bắt buộc** đọc qua giao thức Delta; đọc thẳng file Parquet sẽ sai.
  - Hệ sinh thái AWS (Athena, Glue) hỗ trợ Iceberg sâu hơn Delta; nếu Phase 2 cần các dịch vụ này có thể phải cân nhắc lại.

## Phương án đã cân nhắc

| Phương án | Lý do không chọn |
| --- | --- |
| Parquet thuần (data lake) | Không có transaction, không kiểm soát schema |
| Apache Iceberg | Hỗ trợ AWS tốt, nhưng cần catalog ngay từ đầu; thêm thành phần trong Phase 1 |
| Apache Hudi | Cộng đồng và tài liệu cho nhóm nhỏ hơn; cấu hình phức tạp hơn cho nhu cầu hiện tại |

## Điều kiện xem xét lại

- Phase 2 cần Athena/Glue hoặc dịch vụ AWS chỉ hỗ trợ tốt Iceberg.
- Cần nhiều bên ghi đồng thời vào cùng bảng.
