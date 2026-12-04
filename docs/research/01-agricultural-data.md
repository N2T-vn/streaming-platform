# YC1 — Các loại dữ liệu liên quan đến vùng trồng nông nghiệp

> **Phạm vi tài liệu:** phân loại các nhóm dữ liệu của một vùng trồng, đặc tính kỹ thuật của từng nhóm (tần suất, khối lượng, định dạng, độ trễ chấp nhận được) và lý do Phase 1 chỉ đưa ba luồng vào pipeline. Phần mô tả **chi tiết giống mè Việt Nam và quy trình canh tác** sẽ được bổ sung vào báo cáo từ các tài liệu trong [`docs/refer/`](../refer/); tài liệu này chỉ giữ phần cần cho thiết kế hệ thống.

## 1. Phân loại dữ liệu vùng trồng

| Nhóm | Ví dụ | Nguồn | Tần suất / dạng | Đặc tính kỹ thuật |
|---|---|---|---|---|
| **Cảm biến đất** | Độ ẩm đất (%VWC), nhiệt độ đất, độ dẫn điện EC, pin, RSSI | Node cảm biến tại ô trồng, qua gateway LoRa/NB-IoT | Chuỗi thời gian, 5–30 phút/lần | Khối lượng nhỏ mỗi bản ghi nhưng liên tục; có nhiễu, mất gói, gửi trễ, gửi trùng |
| **Khí tượng tại chỗ** | Nhiệt độ/ẩm không khí, mưa, gió, bức xạ | Trạm thời tiết của trang trại | Chuỗi thời gian, 5–15 phút/lần | Một trạm phục vụ nhiều ô; lượng mưa là đại lượng cộng dồn theo khoảng |
| **Khí tượng bên ngoài** | Dự báo thời tiết, dữ liệu trạm quốc gia | API dịch vụ thời tiết | Theo giờ/ngày, kéo về theo lịch | Không do thiết bị sinh; cần đối soát với trạm tại chỗ |
| **Nhật ký canh tác** | Gieo, tỉa, bón phân, làm cỏ, tưới, kiểm tra sâu bệnh, thu hoạch | Người quản lý nhập qua ứng dụng | Sự kiện thưa, không đều | Bán cấu trúc (chi tiết phụ thuộc loại hoạt động); thường ghi muộn so với thời điểm thực hiện |
| **Danh mục và cấu hình** | Trang trại, ô, thiết bị, giống, ngày gieo, loại đất, khả năng giữ nước | Đăng ký ban đầu, ít thay đổi | Dữ liệu tham chiếu | Quyết định ánh xạ thiết bị → ô → trang trại → tenant; phải đáng tin cậy |
| **Tri thức nông học** | Giai đoạn sinh trưởng theo giống, quy trình kỹ thuật, ngưỡng cảnh báo | Tài liệu khuyến nông, viện nghiên cứu | Tĩnh, có phiên bản | Dùng để diễn giải số đo (ví dụ độ ẩm thấp ở giai đoạn ra hoa nghiêm trọng hơn) |
| **Viễn thám** | Ảnh vệ tinh (NDVI), ảnh drone | Sentinel/Landsat, drone | Ảnh raster, vài ngày/lần | Khối lượng lớn mỗi lần, xử lý theo lô, khác hẳn dữ liệu cảm biến |
| **Hình ảnh hiện trường** | Ảnh lá/sâu bệnh | Điện thoại, camera | Không đều | Dữ liệu phi cấu trúc, cần mô hình thị giác |
| **Sản lượng và thị trường** | Năng suất từng ô, giá bán | Ghi nhận cuối vụ, nguồn thị trường | Theo vụ / theo ngày | Khối lượng nhỏ, giá trị cho phân tích dài hạn |

## 2. Đặc tính dữ liệu dòng cần hệ thống xử lý

Ba nhóm đầu (cảm biến đất, khí tượng tại chỗ, nhật ký canh tác) có những đặc tính chung quyết định thiết kế pipeline:

1. **Liên tục và không giới hạn (unbounded):** dữ liệu đến suốt vụ, không có “cuối tập dữ liệu”.
2. **Thời gian sự kiện khác thời gian nhận:** thiết bị có thể gửi lại sau khi mất kết nối; nhật ký canh tác thường được nhập sau khi làm. Cần tách *event time* với *ingestion time* và có cơ chế watermark.
3. **Trùng lặp và mất gói:** giao thức IoT phổ biến (MQTT QoS 1) đảm bảo *at-least-once*, nên bản trùng là bình thường và phải được loại ở tầng xử lý.
4. **Chất lượng không đồng đều:** giá trị ngoài khoảng vật lý, cảm biến kẹt (stuck), pin yếu. Cần giữ lại dữ liệu để kiểm toán nhưng gắn cờ chất lượng.
5. **Nhiều tenant, mỗi tenant nhỏ:** mỗi trang trại chỉ có vài chục thiết bị; tổng lưu lượng nhỏ nhưng phải cách ly dữ liệu giữa các chủ trang trại.
6. **Giá trị theo cửa sổ thời gian:** quyết định canh tác dựa trên xu hướng theo giờ/ngày hơn là từng điểm đo đơn lẻ.

## 3. Dữ liệu được chọn cho Phase 1

| Nhóm | Phase 1 | Hình thức | Lý do |
|---|---|---|---|
| Cảm biến đất | **Có** | Topic `soil-readings`, schema [`soil-reading.v1`](../../schemas/soil-reading.v1.schema.json) | Luồng chính, tần suất cao nhất, đại diện cho dữ liệu IoT |
| Khí tượng tại chỗ | **Có** | Topic `weather-readings`, schema [`weather-reading.v1`](../../schemas/weather-reading.v1.schema.json) | Cần cho cảnh báo úng/khô hạn; minh họa join theo cửa sổ farm-level với block-level |
| Nhật ký canh tác | **Có** | Topic `farm-activities`, schema [`farm-activity.v1`](../../schemas/farm-activity.v1.schema.json) | Dữ liệu bán cấu trúc, thưa, đến muộn — kiểm thử khả năng xử lý schema linh hoạt |
| Danh mục và cấu hình | **Có** (tham chiếu) | [`data/reference/`](../../data/reference/): `farms.json`, `blocks.json`, `varieties.json`, `protocol.json` | Nguồn tin cậy cho tenant mapping, giai đoạn sinh trưởng và ngưỡng |
| Tri thức nông học | **Có** (tham chiếu) | `varieties.json` (giai đoạn theo giống), `protocol.json` (quy trình mè đen Bình Thuận) | Diễn giải số đo theo ngữ cảnh cây mè |
| Khí tượng bên ngoài | Không | — | Không phải dữ liệu dòng từ thiết bị; để Phase 2 |
| Viễn thám, hình ảnh | Không | — | Đặc tính batch/phi cấu trúc khác hẳn; vượt phạm vi cloud streaming |
| Sản lượng, thị trường | Không | — | Cần dữ liệu nhiều vụ thực tế |

**Dữ liệu mô phỏng:** Phase 1 không có cảm biến thật. [Generator](../../services/replayer/generator.py) sinh dữ liệu có seed để tái lập, cho hai trang trại thuộc hai tenant. Các giá trị và ngưỡng là **giả định mô phỏng** dựa trên tài liệu tham khảo, không phải số đo thực địa; báo cáo phải nói rõ điều này.

## 4. Dữ liệu đặc thù cây mè dùng trong hệ thống

Các trường dưới đây đã có trong dữ liệu tham chiếu và được dùng cho phân tích nông học tối thiểu (P0-13 trong [scope](../scope.md)):

| Trường | File | Dùng để |
|---|---|---|
| `variety_code`, `sowing_date` | `blocks.json` | Tính số ngày sau gieo (DAS) của từng ô |
| `stages[].from_das/to_das` | `varieties.json` | Xác định giai đoạn sinh trưởng: nảy mầm, sinh trưởng thân lá, ra hoa, tạo quả, chín |
| `field_capacity_pct`, `wilting_point_pct`, `drainage` | `blocks.json` | Ngưỡng độ ẩm thấp và nguy cơ úng theo loại đất của từng ô |
| `activities[].day_offset`, `required` | `protocol.json` | Kiểm tra tuân thủ quy trình canh tác (P1) |

Cây mè chịu hạn tương đối nhưng **rất nhạy với ngập úng**, và nhạy với thiếu nước ở giai đoạn ra hoa – tạo quả. Đây là cơ sở chọn hai cảnh báo của Phase 1 (độ ẩm thấp, nguy cơ úng).

## 5. Nội dung bổ sung khi viết báo cáo

- Tổng hợp các giống mè tại Việt Nam (nguồn gốc, thời gian sinh trưởng, năng suất, hàm lượng dầu) từ `Tong_hop_giong_me_Viet_Nam_2026.pdf`.
- Quy trình kỹ thuật canh tác mè đen 2 vỏ Bình Thuận (làm đất, gieo, bón phân, tưới tiêu, phòng trừ sâu bệnh, thu hoạch) từ file `.docx` tương ứng.
- Đối chiếu các ngưỡng mô phỏng trong `data/reference/` với tài liệu, ghi rõ phần nào là giả định của nhóm.
