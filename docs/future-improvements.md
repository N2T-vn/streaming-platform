# Future improvements

Tài liệu này là nơi duy nhất mô tả Phase 2; các mục sau chưa phải cam kết Phase 1.

- Thiết bị IoT thật và device identity/certificate, giữ nguyên event schema nếu có thể.
- Compute cloud hoặc managed streaming khi benchmark Phase 1 chứng minh local Compose không đủ.
- Monitoring, alerting vận hành, backup và reliability procedures.
- Mở rộng tenant self-service, device management và role model sau khi isolation Phase 1 ổn định.
- Advanced analytics, water-stress/yield prediction và AI hỗ trợ ra quyết định khi có dữ liệu nhiều vụ thực tế.
- Serving layer tối ưu hơn nếu benchmark historical query cho thấy PostgreSQL/DuckDB hiện tại không phù hợp.
- Catalog/query services hoặc notification channels chỉ được cân nhắc sau khi có nhu cầu và số liệu chi phí.

Mọi thay đổi kiến trúc lớn cần ADR mới và dựa trên benchmark/correctness evidence từ Phase 1. Không chốt trước dịch vụ Phase 2 hoặc tạo diagram Phase 2 trong tài liệu này.
