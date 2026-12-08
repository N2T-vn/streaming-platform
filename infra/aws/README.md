# Hạ tầng AWS

> Phụ trách: Cloud/DevOps. Kiến trúc: [docs/architecture.md](../../docs/architecture.md). Hướng dẫn phát triển và S3 boundary: [docs/development-guide.md](../../docs/development-guide.md).
>
> Cập nhật 2026-11-20: Phase 1 quản lý hạ tầng AWS bằng **Terraform** (mục 0, Planned). Script `bootstrap-s3.sh` và các file IAM JSON hiện có là giải pháp tạm; chúng được giữ nguyên để tham chiếu và sẽ được thay bằng Terraform. **Không chạy cả hai cách trên cùng một bucket.**

## 0. Tổ chức Terraform dự kiến (Planned – chưa có code)

```
infra/aws/terraform/
├── bootstrap/            # chạy một lần: bucket chứa Terraform state (khóa state bằng S3 lockfile, Terraform ≥ 1.10, không cần DynamoDB)
├── modules/
│   ├── lakehouse-bucket/ # bucket, block public access, SSE-S3, lifecycle ci/
│   ├── iam-dev/          # IAM user/group cho dev, policy theo prefix dev*
│   ├── iam-ci/           # OIDC provider + role cho GitHub Actions, policy prefix ci/
│   ├── budget/           # AWS Budgets 20 USD/tháng
│   └── ec2-demo/         # (tùy chọn) EC2 + instance role + security group
└── envs/
    └── phase1/           # main.tf ghép các module, backend S3 cho state
```

| Tài nguyên AWS | Bắt buộc Phase 1 | Ghi chú |
| --- | --- | --- |
| S3 bucket lakehouse | Có | `agristream-lakehouse-<suffix>`, `ap-southeast-1` |
| S3 bucket cho Terraform state | Có | Tách riêng khỏi bucket lakehouse; bật versioning; `use_lockfile = true` |
| IAM cho dev | Có | Quyền theo prefix `dev*` |
| IAM OIDC role cho CI | Có | Quyền theo prefix `ci/` |
| AWS Budgets | Có | Cảnh báo email |
| EC2 demo, instance role, security group | Tùy chọn | Cuối Phase 1 |

Quy tắc: `terraform plan` chạy trong CI (Stage 1) khi có code; `terraform apply` chỉ chạy tay bởi Cloud/DevOps; file state không bao giờ commit.

---

Các mục dưới đây mô tả cách làm **tạm thời** bằng script và AWS CLI.

## File cấu hình cho giai đoạn 3–5 (dựng thủ công trên Console)

Thay `agristream-lakehouse-CHANGE-ME`, `ACCOUNT_ID`, `KMS_KEY_ID` trước khi dán vào Console. Prefix S3: `dev-*` cho máy local, `exp-*` cho các lần chạy trên EC2, `artifacts/` chứa gói code đưa lên EC2.

| File | Dùng cho |
| --- | --- |
| `iam-policy-dev.json` | Group `agristream-developers`: đọc/ghi `dev*`, đọc kết quả `exp-*` (dashboard), tải gói code lên `artifacts/` |
| `iam-policy-spark-ec2.json` | Role `agristream-spark-ec2` (kèm `AmazonSSMManagedInstanceCore`): đọc/ghi `exp-*`, đọc `artifacts/`, IAM auth với MSK cluster `agristream-msk` |
| `iam-policy-iot-kafka.json` + `iot-trust-policy.json` | Role `agristream-iot-kafka` do IoT Core dùng: ENI cho VPC destination, đọc secret `AmazonMSK_iot` |
| `msk-cluster-config.properties` | MSK cluster configuration `agristream-msk-config` |
| `ec2-user-data.sh` | User data của EC2 Spark: Docker, Compose, Buildx |

## 1. Bucket (làm một lần)

```bash
AWS_REGION=ap-southeast-1 ./infra/aws/bootstrap-s3.sh agristream-lakehouse-<suffix>
```

Script tạo bucket, chặn truy cập công khai, bật mã hóa SSE-S3 và lifecycle xóa dữ liệu `ci/` sau 1 ngày. Sau đó thay `agristream-lakehouse-CHANGE-ME` trong các file `iam-policy-*.json` và `.env.example` bằng tên bucket thật.

## 2. Quyền cho từng thành viên

1. Tạo IAM policy `agristream-lakehouse-dev` từ `iam-policy-dev.json` (chỉ đọc/ghi các prefix `dev/` và `dev-*`).
2. Mỗi thành viên một IAM user gắn policy này; tạo access key và gửi riêng cho từng người.
3. Mỗi người điền `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` vào file `.env` của mình, rồi chạy `make check-s3`.

Không dùng tài khoản root hoặc quyền quản trị để chạy hệ thống.

## 3. Quyền cho CI (GitHub Actions)

1. Thêm OIDC provider `token.actions.githubusercontent.com` vào tài khoản AWS.
2. Tạo IAM role với trust policy `github-oidc-trust.json` (thay `ACCOUNT_ID`, `GITHUB_OWNER`, `GITHUB_REPO`) và permission policy `iam-policy-ci.json`.
3. Thêm biến repository `AWS_CI_ROLE_ARN` và `LAKEHOUSE_BUCKET` trong GitHub (Settings → Secrets and variables → Actions → Variables). Job kiểm thử S3 trong CI chỉ chạy khi có hai biến này.

## 4. Kiểm soát chi phí

- AWS Budgets: tạo budget chi phí hằng tháng 20 USD, cảnh báo email ở 50% và 100%.
- Tắt stack bằng `make down` khi không làm việc.
- Theo dõi số request S3 trong Cost Explorer sau mỗi lần replay dài.
