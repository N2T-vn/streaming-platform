# Phạm vi Phase 1 – Đồ án chuyên ngành

> Phụ trách: cả nhóm. Tài liệu này chốt hệ thống **làm gì** trong Phase 1 và **khi nào được coi là xong**. Cách làm: [architecture.md](architecture.md). Phase 2: [phase2-roadmap.md](phase2-roadmap.md).
>
> Cập nhật 2026-11-20: chuyển sang mô hình nhiều khách hàng (multi-tenant), thêm PostgreSQL, đưa Terraform và demo EC2 (tùy chọn) vào Phase 1, thay quyền SQL của chatbot bằng công cụ có tham số. Bản trước giả định một người dùng quản lý toàn vùng.

## 1. Mục tiêu

1. Xây dựng nền tảng **end-to-end tối thiểu**: dữ liệu mô phỏng → Kafka → Spark → lakehouse trên S3 → web và trợ lý AI.
2. Chứng minh **tách dữ liệu giữa các khách hàng** trên hạ tầng dùng chung.
3. Có **số liệu đánh giá định lượng**: độ đúng của dữ liệu qua các tầng, độ chính xác cảnh báo, độ trễ, khả năng phục hồi, tách dữ liệu.

## 2. Phạm vi chức năng

**Must** = bắt buộc để Phase 1 hoàn thành. **Optional** = làm nếu còn thời gian; không làm không ảnh hưởng việc hoàn thành.

| ID | Chức năng | Mức | Tiêu chí chấp nhận |
| --- | --- | --- | --- |
| F1 | Sinh dữ liệu mô phỏng | Must | Sinh đủ 3 nguồn cho ≥ 2 trang trại theo `schemas/`; cùng seed cho cùng kết quả; xuất kèm `scenarios.json` |
| F2 | Phát lại vào Kafka | Must | Phát đúng thứ tự thời gian sự kiện; hệ số tốc độ x1–x1000; chọn được khoảng thời gian |
| F3 | Ghi Bronze | Must | Mọi message ghi nguyên trạng vào Delta trên S3; số bản ghi Bronze = số message đã gửi |
| F4 | Làm sạch và gắn danh tính khách hàng (Silver) | Must | Loại trùng, đánh dấu giá trị vô lý, xử lý dữ liệu trễ tới 2 giờ; `tenant_id` gắn từ sổ đăng ký thiết bị; bản ghi từ thiết bị không đăng ký bị loại vào vùng cách ly |
| F5 | Tổng hợp (Gold) | Must | Chỉ số theo ô/giờ và theo ô/ngày, có `tenant_id` |
| F6 | Cảnh báo | Must | 8 loại cảnh báo trong `alert.v1.schema.json`; ghi Gold, Kafka và PostgreSQL |
| F7 | Trạng thái mới nhất (serving) | Must | PostgreSQL có số đo và trạng thái mới nhất của mỗi ô, cập nhật sau mỗi micro-batch |
| F8 | Đăng nhập và phân quyền | Must | Người dùng chỉ truy cập được trang trại thuộc khách hàng của mình; các khách hàng demo tạo sẵn |
| F9 | Dashboard thời gian thực | Must | Tổng quan trang trại, trạng thái từng ô, danh sách cảnh báo; tự cập nhật không cần tải lại trang |
| F10 | Xem lịch sử | Must | Chỉ số theo giờ/ngày của một ô trong khoảng thời gian chọn; nhật ký canh tác so với quy trình |
| F11 | Trợ lý AI – tra cứu và giải thích | Must | Trả lời các nhóm câu hỏi L1–L2 trong [ai-query-contract.md](ai-query-contract.md) chỉ bằng công cụ được cấp quyền |
| F12 | Phục hồi khi lỗi | Must | Dừng Spark giữa chừng rồi khởi động lại: không mất, không trùng dữ liệu |
| F13 | CI | Must | Mỗi pull request tự chạy kiểm tra Stage 0–1 trong [ci-cd.md](ci-cd.md) |
| F14 | Hạ tầng AWS bằng Terraform | Must | Bucket S3 và IAM được tạo bằng Terraform; không tạo tay trên console |
| F15 | Tự đăng ký tài khoản, tạo/sửa trang trại và ô | Optional | Người dùng mới tạo khách hàng, trang trại, ô qua web |
| F16 | Cân bằng nước, điểm tuân thủ quy trình | Optional | Mưa − ET0 theo ngày; điểm tuân thủ dựa trên quy tắc |
| F17 | Cấu hình ngưỡng cảnh báo theo trang trại | Optional | Lưu trong PostgreSQL; Spark áp dụng ở micro-batch kế tiếp |
| F18 | Xác nhận đã xử lý cảnh báo | Optional | Trạng thái cảnh báo: mở → đã xem → đã xử lý |
| F19 | Giám sát pipeline | Optional | Consumer lag, throughput, thời gian micro-batch trên Grafana |
| F20 | Demo trên một EC2 | Optional | Toàn bộ stack Docker Compose chạy trên một EC2, truy cập được qua trình duyệt |

## 3. Yêu cầu phi chức năng

Đây là **mục tiêu thiết kế**; giá trị thực đo theo [testing-strategy.md](testing-strategy.md).

| Chỉ tiêu | Mục tiêu |
| --- | --- |
| Tách dữ liệu | 0 trường hợp truy cập được dữ liệu khách hàng khác trong toàn bộ kịch bản kiểm thử (API và chatbot) |
| Độ trễ xử lý (giờ thật, từ `sent_at` đến khi cảnh báo xuất hiện trên topic `alerts`) | p95 ≤ 60 giây |
| Độ tươi dữ liệu trên dashboard (giờ thật, từ khi Gold ghi đến khi hiển thị) | ≤ 5 giây |
| Thông lượng | Ổn định ở x1000 (~26 message/giây); ghi nhận giới hạn khi tăng tới x10 000 |
| Độ chính xác cảnh báo | Recall ≥ 90%, precision ≥ 90% so với `scenarios.json` |
| Trợ lý AI | ≥ 16/20 câu hỏi đánh giá đạt; p95 thời gian trả lời ≤ 15 giây |
| Chi phí AWS | ≤ 20 USD/tháng, có AWS Budgets cảnh báo |

## 4. Ngoài phạm vi Phase 1

| Hạng mục | Ghi chú |
| --- | --- |
| Thiết bị IoT thật, MQTT, xác thực thiết bị | Phase 2 |
| Kubernetes, Amazon MSK, EMR, Glue, Athena | Không là phụ thuộc của Phase 1 |
| DynamoDB làm serving store | Không dùng; serving dùng PostgreSQL |
| MinIO | Đã loại bỏ ([ADR-0001](adr/0001-use-amazon-s3.md)) |
| Dự báo sản lượng, dự báo căng thẳng nước, MLOps | Phase 2 |
| Trợ lý AI mức L3–L4 (đánh giá tác động, đề xuất phương án) | Phase 2 |
| Gửi thông báo qua Zalo/SMS/email | Phase 2 |
| Truy xuất nguồn gốc, QR, dữ liệu sau thu hoạch | Phase 2 hoặc ngoài phạm vi |
| High availability, Kafka nhiều broker | Phase 2 |

## 5. Deliverable theo vai trò

| Vai trò | Deliverable |
| --- | --- |
| Cloud/DevOps | Docker Compose (Kafka, PostgreSQL, Spark); image Spark; Terraform cho S3/IAM; job Bronze và khung Spark; luồng ghi PostgreSQL từ Spark; CI Stage 0–4; kịch bản đối soát, hiệu năng, phục hồi; (tùy chọn) demo EC2 |
| FullStack | Replayer; xác thực và phân quyền; backend API theo [api-contracts.md](api-contracts.md); WebSocket; dashboard; quản lý trang trại (tùy chọn) |
| AI | Bộ sinh dữ liệu và `scenarios.json`; logic Silver/Gold và quy tắc cảnh báo; công cụ dữ liệu cho chatbot; bộ 20 câu hỏi đánh giá |

## 6. Demo end-to-end tối thiểu

1. Hai người dùng thuộc hai khách hàng khác nhau đăng nhập trên hai trình duyệt.
2. Replayer phát dữ liệu ở tốc độ x1000.
3. Dashboard của mỗi người chỉ hiển thị trang trại của họ và cập nhật liên tục.
4. Một tình huống úng cài sẵn xuất hiện → cảnh báo hiện trên dashboard của đúng khách hàng.
5. Người dùng hỏi chatbot "Có ô nào đang bị úng không?" → câu trả lời khớp cảnh báo, kèm thời điểm dữ liệu.
6. Người dùng A hỏi chatbot về trang trại của B → bị từ chối.
7. Dừng Spark, khởi động lại → đối soát số lượng vẫn đúng.

## 7. Định nghĩa hoàn thành Phase 1

Phase 1 hoàn thành khi **tất cả** điều kiện sau đạt:

- [ ] Toàn bộ chức năng **Must** đạt tiêu chí chấp nhận.
- [ ] Demo mục 6 chạy trọn vẹn từ một môi trường dựng mới (`make up` + Terraform).
- [ ] Các kiểm thử bắt buộc trong [testing-strategy.md](testing-strategy.md) đạt, có báo cáo kết quả.
- [ ] Không có trường hợp rò rỉ dữ liệu giữa khách hàng trong kiểm thử.
- [ ] Tài liệu trong `docs/` phản ánh đúng trạng thái triển khai.
- [ ] Báo cáo đồ án có số liệu thực đo cho các chỉ tiêu ở mục 3.
