# Tài liệu dự án

Đọc theo thứ tự nếu mới tham gia: tổng quan → phạm vi → kiến trúc → luồng dữ liệu → mô hình khách hàng.

| Tài liệu | Nội dung | Chủ sở hữu |
| --- | --- | --- |
| [project-overview.md](project-overview.md) | Bài toán, người dùng, năng lực sản phẩm, quan hệ Phase 1–2 | Cả nhóm |
| [phase1-scope.md](phase1-scope.md) | Phạm vi, tiêu chí chấp nhận, định nghĩa hoàn thành Phase 1 | Cả nhóm |
| [architecture.md](architecture.md) | Thành phần, phân tách dữ liệu, lakehouse, giới hạn | Cloud/DevOps |
| [data-flow.md](data-flow.md) | 8 luồng dữ liệu, các khái niệm thời gian | Cloud/DevOps |
| [multi-tenancy.md](multi-tenancy.md) | Tenant, xác thực/phân quyền, tách dữ liệu, kịch bản kiểm thử | Cloud/DevOps + FullStack |
| [schema.md](schema.md) | Schema sự kiện, định danh, ngưỡng nghiệp vụ, TODO | Cloud/DevOps + AI |
| [topics.md](topics.md) | Hợp đồng Kafka topic | Cloud/DevOps + AI |
| [api-contracts.md](api-contracts.md) | API (bản nháp) | FullStack |
| [api/openapi.yaml](api/openapi.yaml), [api/websocket.md](api/websocket.md) | Đặc tả chi tiết API (bản nháp) | FullStack |
| [ai-query-contract.md](ai-query-contract.md) | Công cụ và phạm vi của chatbot | AI |
| [development-setup.md](development-setup.md) | Cài đặt môi trường, xử lý sự cố | Cloud/DevOps |
| [deployment.md](deployment.md) | Các giai đoạn triển khai | Cloud/DevOps |
| [testing-strategy.md](testing-strategy.md) | Danh mục kiểm thử, kiểm thử nào chạy trong CI | Cả nhóm |
| [test-spec.md](test-spec.md) | Kết quả mong đợi chi tiết, cách chấm | Cả nhóm |
| [ci-cd.md](ci-cd.md) | CI theo stage | Cloud/DevOps |
| [team-workflow.md](team-workflow.md) | Sở hữu, PR, bàn giao, Definition of Done | Cả nhóm |
| [phase2-roadmap.md](phase2-roadmap.md) | Mục tiêu và ý tưởng Phase 2 | Cả nhóm |
| [adr/](adr/README.md) | Quyết định kiến trúc | Cloud/DevOps |

**Quy ước:** tài liệu ghi điều **đã quyết định**, đánh dấu rõ điều **chưa quyết định** (TODO, câu hỏi mở), và không mô tả thành phần là "đã hoạt động" khi chưa có code và test. Trạng thái triển khai chỉ ghi ở [README gốc](../README.md#trạng-thái-triển-khai).
