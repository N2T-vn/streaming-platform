# CI/CD

> Phụ trách: Cloud/DevOps. Workflow hiện có: [`.github/workflows/ci.yml`](../.github/workflows/ci.yml). Danh mục kiểm thử: [testing-strategy.md](testing-strategy.md).
> CI được bổ sung **dần theo stage**; stage sau chỉ bật khi thành phần tương ứng đã có code.

## Các stage

| Stage | Nội dung | Điều kiện bật | Bắt buộc để merge | Trạng thái |
| --- | --- | --- | --- | --- |
| 0. Kiểm tra repo và cấu hình | `docker compose config`, shellcheck, JSON Schema + dữ liệu mẫu, OpenAPI hợp lệ, link Markdown | Luôn | **Có** | Implemented, not yet validated trên GitHub (trừ kiểm tra link: Planned) |
| 1. Lint và unit test | Lint Python (ruff) và frontend; unit test từng service; `terraform fmt -check`, `terraform validate` | Khi service tương ứng có code | **Có** | Planned |
| 2. Build image | Build Dockerfile của replayer, Spark, backend, AI, dashboard; hadolint | Khi có Dockerfile | **Có** | Planned |
| 3. Tích hợp streaming | Dựng Kafka (+ PostgreSQL, Spark), gửi/nhận thử, replay dataset nhỏ | Kafka: đã có (smoke test); phần còn lại khi có Spark | Có cho Kafka smoke test; tùy chọn cho phần Spark lúc đầu (chạy trên `main`) | Kafka smoke test: Implemented, not yet validated |
| 4. Tích hợp S3 | OIDC → ghi/đọc `ci/<run_id>/`; sau này: Spark ghi Delta, DuckDB đọc | Khi có biến `AWS_CI_ROLE_ARN`, `LAKEHOUSE_BUCKET` | Tùy chọn (chạy trên `main` và theo yêu cầu) | Probe S3: Implemented, not yet validated |
| 5. Triển khai có kiểm soát | Đẩy image lên registry; triển khai lên EC2 demo bằng tay (workflow `workflow_dispatch`) | Khi có demo EC2 | Không | Planned |

**Không** làm trong Phase 1: tự động triển khai production, triển khai khi merge, canary/blue-green.

## Nguyên tắc

- Một workflow `ci.yml` cho Stage 0–4; Stage 5 tách workflow riêng, chỉ chạy tay.
- Job chỉ chạy khi file liên quan thay đổi (`paths` filter) để CI nhanh.
- Không lưu access key AWS trong GitHub; dùng OIDC ([infra/aws/README.md](../infra/aws/README.md)).
- Pull request từ fork không chạy Stage 4–5.
- Mỗi stage mới bắt đầu ở chế độ **không chặn merge** trong một tuần để ổn định, sau đó chuyển thành bắt buộc (trừ Stage 4–5).
- Thời gian mục tiêu cho các check bắt buộc: dưới 10 phút.

## Branch protection cho `main`

- Bắt buộc pull request, ít nhất 1 review.
- Bắt buộc các check của Stage 0 (và Stage 1–2 khi đã bật).
- Không cho push trực tiếp, không cho force push.
