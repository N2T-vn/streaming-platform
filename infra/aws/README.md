# Hạ tầng AWS

Hạ tầng của luồng cloud (VPC, IoT Core, Kafka trên EC2 hoặc Amazon MSK, EC2 Spark, IAM) được tạo bằng Terraform trong
[terraform/](terraform/README.md) và chạy từ AWS CloudShell theo [docs/cloud-experiments.md](../../docs/cloud-experiments.md).
Thư mục này chứa phần dùng chung nằm ngoài Terraform.

## Bucket lakehouse (làm một lần)

```bash
AWS_REGION=ap-southeast-1 ./infra/aws/bootstrap-s3.sh agristream-lakehouse-<suffix>
```

Script tạo bucket, chặn truy cập công khai, bật mã hóa SSE-S3 và lifecycle xóa dữ liệu `ci/` sau 1 ngày. Bucket không do
Terraform quản lý, nên `terraform destroy` không xóa dữ liệu. Prefix: `exp-kafka-ec2/`, `exp-msk/` cho hai kiến trúc,
`dev-*` cho máy local, `iot-errors/` cho error action của IoT rule.

## File cấu hình

| File | Dùng cho |
|---|---|
| `bootstrap-s3.sh` | Tạo bucket lakehouse |
| `iam-policy-dev.json` | Quyền cho máy dev: đọc/ghi `dev*`, đọc `exp-*` |
| `iam-policy-ci.json`, `github-oidc-trust.json` | Role cho GitHub Actions (OIDC), dùng cho job kiểm thử S3 trong CI |
| `iam-policy-spark-ec2.json`, `iam-policy-iot-kafka.json`, `iot-trust-policy.json`, `msk-cluster-config.properties`, `ec2-user-data.sh` | Cấu hình tương ứng khi dựng thủ công trên Console; khi dùng Terraform, các quyền và cấu hình này nằm trong module Terraform |

Thay `agristream-lakehouse-CHANGE-ME`, `ACCOUNT_ID`, `GITHUB_OWNER`, `GITHUB_REPO` bằng giá trị thật trước khi dùng.

## CI (GitHub Actions)

1. Thêm OIDC provider `token.actions.githubusercontent.com` vào tài khoản AWS.
2. Tạo IAM role với trust policy `github-oidc-trust.json` và permission policy `iam-policy-ci.json`.
3. Thêm biến repository `AWS_CI_ROLE_ARN` và `LAKEHOUSE_BUCKET`. Job kiểm thử S3 chỉ chạy khi có hai biến này.

## Quy tắc

- Không dùng tài khoản root hay access key dài hạn để chạy hệ thống; Terraform chạy bằng phiên CloudShell.
- Không mở cổng dashboard (8000) ra Internet; dùng Session Manager port forwarding.
- `terraform destroy` sau mỗi buổi thí nghiệm; đặt AWS Budgets để cảnh báo chi phí.
