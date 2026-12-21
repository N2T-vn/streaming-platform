# Dashboard (frontend)

Frontend của dashboard AgriStream: HTML, CSS và JavaScript thuần trong `public/`, không cần build. Backend
[services/web-api](../web-api/README.md) phục vụ các file này tại `/` và cung cấp API, SSE.

| File | Nội dung |
|---|---|
| `public/index.html` | Khung trang: bộ chọn Farm 1 / Farm 2 / Thông tin chung |
| `public/dashboard.js` | Gọi API, nhận SSE `/api/stream`, cập nhật dữ liệu trực tiếp, phân tích, luồng dữ liệu và trang vùng |
| `public/styles.css` | Giao diện |

Cách chạy và nội dung từng phần: xem [services/web-api/README.md](../web-api/README.md).
