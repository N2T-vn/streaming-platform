# Định hướng Phase 2 – Đồ án tốt nghiệp

> Phase 2 mở rộng nền tảng Phase 1. Mục 1 là **mục tiêu đã xác nhận**; mục 2 là **ý tưởng cần nghiên cứu khả thi** trước khi cam kết. Không mục nào ở đây là phụ thuộc của Phase 1.

## 1. Mục tiêu đã xác nhận

| ID | Mục tiêu | Mô tả | Phụ thuộc vào kết quả Phase 1 |
| --- | --- | --- | --- |
| P2-1 | Thiết bị IoT thật | Ít nhất một bộ node cảm biến đất + trạm thời tiết thật gửi dữ liệu theo cùng schema | Schema và pipeline ổn định |
| P2-2 | Xác thực thiết bị | Mỗi thiết bị có danh tính riêng (chứng chỉ); tiếp nhận qua MQTT; sổ đăng ký gắn với danh tính đã xác minh | Mô hình sổ đăng ký thiết bị Phase 1 |
| P2-3 | Trợ lý AI hỗ trợ ra quyết định | Mức L3–L4: đánh giá tác động, đề xuất và so sánh phương án xử lý, có dẫn nguồn quy trình | Bộ đánh giá chatbot Phase 1 |
| P2-4 | Giám sát và độ tin cậy | Theo dõi pipeline có cảnh báo vận hành; quy trình xử lý sự cố; sao lưu PostgreSQL | Số liệu vận hành Phase 1 |
| P2-5 | Mở rộng nhiều khách hàng | Tự đăng ký, quản lý thiết bị qua web, vai trò chi tiết, kiểm thử tách dữ liệu tự động đầy đủ | Mô hình tenant Phase 1 |
| P2-6 | Đưa nền tảng lên cloud | Compute chạy trên AWS với hạ tầng đầy đủ bằng Terraform | Demo EC2 và số liệu chi phí Phase 1 |

## 2. Ý tưởng cần nghiên cứu khả thi

| ID | Ý tưởng | Câu hỏi cần trả lời trước khi làm |
| --- | --- | --- |
| R-1 | Dự báo căng thẳng nước (water stress) theo ô | Có đủ dữ liệu huấn luyện không (dữ liệu mô phỏng chỉ học lại bộ sinh)? Chỉ số nào (độ ẩm đất, ET0, giai đoạn) là đủ? |
| R-2 | Dự báo sản lượng | Cần dữ liệu nhiều vụ có sản lượng thật; nếu không có, chỉ làm được mô hình minh họa |
| R-3 | Dịch vụ streaming/xử lý managed (Amazon MSK, EMR Serverless, AWS IoT Core) | Thông lượng thực tế có vượt giới hạn đo được ở Phase 1 không? Chi phí cố định theo giờ có chấp nhận được không? |
| R-4 | Tối ưu lớp serving (cache, cơ sở dữ liệu chuỗi thời gian, hoặc vẫn PostgreSQL) | Quyết định dựa trên benchmark độ trễ truy vấn lịch sử ở Phase 1; DynamoDB chỉ cân nhắc nếu số liệu chứng minh |
| R-5 | Catalog và truy vấn (Glue Data Catalog, Athena) | Có nhu cầu truy vấn ad-hoc ngoài backend không? |
| R-6 | Gửi thông báo qua Zalo/SMS/email | Chi phí, quy trình đăng ký dịch vụ; người dùng thật có cần không |
| R-7 | Cách ly mạnh hơn giữa khách hàng (IAM theo prefix khách hàng, PostgreSQL RLS bắt buộc) | Đánh đổi độ phức tạp so với rủi ro ở quy mô dự kiến |
| R-8 | Dữ liệu viễn thám (NDVI) | Nguồn ảnh, độ phân giải phù hợp quy mô ô trồng mè |
| R-9 | Kubernetes | Chỉ khi số service và yêu cầu mở rộng vượt khả năng của một máy chạy Compose |

## 3. Nguyên tắc chuyển từ Phase 1 sang Phase 2

- Mỗi thay đổi kiến trúc lớn có ADR mới, dựa trên số liệu Phase 1.
- Giữ nguyên schema sự kiện khi có thể; thay đổi theo quy trình tiến hóa schema.
- Lakehouse (S3 + Delta Lake) giữ nguyên; dữ liệu Phase 1 tiếp tục dùng được.
