# Tổng quan dự án

> **Multi-Tenant Smart Sesame Farm Monitoring Platform** – nền tảng giám sát trang trại mè nhiều khách hàng.
> Tài liệu này mô tả bài toán và sản phẩm. Chi tiết kỹ thuật: [architecture.md](architecture.md).

## 1. Bối cảnh

Mè (vừng) là cây chịu hạn tương đối nhưng **rất sợ úng**, và **không được để hạn trong giai đoạn ra hoa**. Năng suất phụ thuộc nhiều vào việc tưới, thoát nước và bón phân đúng thời điểm theo quy trình. Phần lớn trang trại mè hiện quản lý bằng kinh nghiệm và quan sát trực tiếp, nên vấn đề thường được phát hiện muộn.

## 2. Vấn đề thực tế

| Vấn đề | Hệ quả |
| --- | --- |
| Không biết độ ẩm đất thực tế từng ô | Phát hiện úng hoặc hạn khi cây đã có triệu chứng |
| Mưa lớn bất thường | Úng cục bộ ở ô thoát nước kém, không ai biết kịp thời |
| Nhật ký canh tác ghi tay, ghi muộn hoặc bỏ sót | Không kiểm soát được việc tuân thủ quy trình (ví dụ bón thúc ngày 15 và 25 sau gieo) |
| Thiết bị đo (nếu có) hỏng hoặc mất kết nối mà không ai biết | Quyết định dựa trên số liệu sai |
| Thông tin nằm rải rác | Chủ trang trại mất thời gian tự tổng hợp |

## 3. Người dùng mục tiêu

| Người dùng | Nhu cầu | Phase |
| --- | --- | --- |
| **Chủ / quản lý trang trại** (người dùng chính) | Biết ô nào đang có vấn đề, xem lịch sử, nhận cảnh báo, hỏi nhanh bằng ngôn ngữ tự nhiên | Phase 1 |
| Nhân viên kỹ thuật của trang trại | Xem dữ liệu của trang trại được phân quyền | Phase 1 (cùng quyền xem), phân vai chi tiết ở Phase 2 |
| Đội vận hành nền tảng | Giám sát pipeline, chi phí, sự cố | Phase 1 (công cụ nội bộ, không phải end user) |

Mỗi chủ trang trại tạo tài khoản, khai báo trang trại và thiết bị IoT của mình, và **chỉ thấy dữ liệu của trang trại mình**.

## 4. Năng lực chính của sản phẩm

1. **Giám sát thời gian thực**: độ ẩm, nhiệt độ, EC đất theo từng ô; thời tiết tại trang trại.
2. **Cảnh báo**: úng, hạn khi ra hoa, sâu bệnh, thiếu hoặc trễ hoạt động bắt buộc, thiết bị lỗi hoặc mất kết nối.
3. **Lịch sử và nhật ký**: chỉ số theo giờ/ngày, nhật ký canh tác so với quy trình chuẩn.
4. **Trợ lý AI**: trả lời câu hỏi về tình trạng trang trại dựa trên dữ liệu thật của chính trang trại đó, và hướng dẫn sử dụng web.

## 5. Giả định về dữ liệu IoT mô phỏng

Phase 1 chưa có thiết bị thật. Dữ liệu được **sinh tổng hợp** và **phát lại** theo thời gian:

- 3 trang trại mè ở Đồng Tháp, 20 ô trồng, giống ĐH-1 và HLVĐ.78, vụ Đông Xuân 2025–2026.
- Mỗi ô một node cảm biến đất, mỗi trang trại một trạm thời tiết, chu kỳ 15 phút; nhật ký canh tác theo quy trình mè đen Bình Thuận.
- Dữ liệu có **lỗi cố ý** (thiếu giá trị, giá trị vô lý, trùng, đến trễ, mất kết nối) và **tình huống canh tác cài sẵn** (úng, hạn, sâu bệnh, bỏ sót bón phân), kèm file đáp án `scenarios.json` để chấm hệ thống.
- Định dạng dữ liệu mô phỏng thiết bị thật, để Phase 2 thay bằng thiết bị thật mà không sửa pipeline.

Chi tiết: [schema.md](schema.md).

## 6. Mô hình nhiều khách hàng

```
Tenant (tài khoản khách hàng) ──< Farm (trang trại) ──< Plot (ô trồng) ──< Device (thiết bị)
     └──< User (người dùng, có vai trò)
```

Mọi khách hàng dùng chung một nền tảng (Kafka, Spark, lakehouse, web), nhưng dữ liệu được gắn danh tính khách hàng **do nền tảng xác định** và được kiểm tra quyền ở mọi điểm truy cập. Chi tiết: [multi-tenancy.md](multi-tenancy.md).

## 7. Lợi ích kỳ vọng

| Đối tượng | Lợi ích |
| --- | --- |
| Chủ trang trại | Phát hiện úng/hạn sớm hơn quan sát thủ công; giảm thời gian tổng hợp thông tin; có bằng chứng tuân thủ quy trình |
| Nhóm dự án | Một nền tảng streaming + lakehouse hoàn chỉnh, có số liệu đánh giá định lượng (độ trễ, độ chính xác cảnh báo, tách dữ liệu) |

Lợi ích cho người dùng thật là **giả thuyết**; Phase 1 chỉ chứng minh được trên dữ liệu mô phỏng.

## 8. Quan hệ Phase 1 – Phase 2

| | Phase 1 – Đồ án chuyên ngành | Phase 2 – Đồ án tốt nghiệp |
| --- | --- | --- |
| Mục tiêu | Nền tảng end-to-end tối thiểu, kiểm chứng được | Mở rộng thành hệ thống gần thực tế |
| Dữ liệu | Mô phỏng, phát lại | Thiết bị IoT thật |
| AI | Tra cứu và giải thích dựa trên dữ liệu | Hỗ trợ ra quyết định, dự báo |
| Hạ tầng | Docker Compose + Amazon S3; có thể demo trên một EC2 | Dịch vụ cloud phù hợp hơn khi có số liệu chứng minh |

Phạm vi Phase 1: [phase1-scope.md](phase1-scope.md). Định hướng Phase 2: [phase2-roadmap.md](phase2-roadmap.md).
