# Hạ tầng AWS

> Phụ trách: Cloud/DevOps. Kiến trúc: [docs/architecture.md](../../docs/architecture.md). Hướng dẫn phát triển và S3 boundary: [docs/development-guide.md](../../docs/development-guide.md).
>
> Cập nhật 2026-12-13: hạ tầng của luồng cloud (VPC, IoT Core, MSK hoặc Kafka trên EC2, EC2 Spark, IAM) được mã hóa bằng **Terraform** trong [terraform/](terraform/README.md): hai root `kafka-ec2` và `msk`, đóng thành hai gói zip, chạy từ AWS CloudShell cùng bộ đo `cloudbench` ([docs/cloud-experiments.md](../../docs/cloud-experiments.md)). Bucket lakehouse, IAM user của thành viên và role CI vẫn làm theo các mục bên dưới.

## 0. Terraform

| Thư mục / biến | Nội dung |
| --- | --- |
| [terraform/kafka-ec2](terraform/README.md), [terraform/msk](terraform/README.md) | Hai root độc lập: IoT Core → Apache Kafka trên EC2 (listener SASL_SSL do user data cấu hình), và IoT Core → Amazon MSK |
| `terraform/modules/` | `network`, `gateway-iot`, `spark-ec2` dùng chung |
| `terraform/scripts/` | Cài Terraform 1.9.8 vào `~/bin`, tạo CSR cho gateway, user data của hai EC2 |
| State | Local, trong thư mục root dưới `~` của CloudShell; plugin ở `/tmp` (`TF_DATA_DIR`) |
| Gói chạy | `python tools/build_bundles.py` → `build/agristream-kafka-ec2.zip`, `build/agristream-msk.zip` |

Quy tắc: `terraform apply` chỉ chạy tay; không commit `terraform.tfvars`, state hay chứng chỉ; `terraform destroy` sau mỗi buổi thí nghiệm. Các file JSON và script trong thư mục này là bản dựng tay ban đầu, giữ để tham chiếu; không dùng song song với Terraform cho cùng tài nguyên.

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

## 4. Dashboard web trên EC2

Dashboard ([services/web-api](../../services/web-api/README.md)) chạy cùng EC2 Spark: `docker compose ... --profile dashboard up -d --build web`. Instance role `agristream-spark-ec2` đã có quyền đọc MSK (Connect, DescribeTopic, ReadData, DescribeGroup, AlterGroup) và đọc `exp-*` trên S3, và security group của EC2 đã được `sg-msk` cho vào cổng 9098, nên không cần cấp thêm. Không mở cổng 8000 trong security group; truy cập bằng Session Manager port forwarding (`portNumber=8000`).

## 5. Kiểm soát chi phí

- AWS Budgets: tạo budget chi phí hằng tháng 20 USD, cảnh báo email ở 50% và 100%.
- Tắt stack bằng `make down` khi không làm việc.
- Theo dõi số request S3 trong Cost Explorer sau mỗi lần replay dài.
