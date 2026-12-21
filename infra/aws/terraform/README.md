# Terraform: AgriStream trên AWS

Có hai Terraform root, mỗi root là một kiến trúc và có state riêng. Chạy từ AWS CloudShell theo [docs/cloud-experiments.md](../../../docs/cloud-experiments.md). Gói zip cho CloudShell được build bằng `python tools/build_bundles.py`.

```text
infra/aws/terraform/
├── kafka-ec2/      root: IoT Core → Apache Kafka (KRaft, 1 node) trên EC2 → Spark EC2 → S3
├── msk/            root: IoT Core → Amazon MSK Provisioned (2 broker)  → Spark EC2 → S3
├── modules/
│   ├── network/      VPC không NAT gateway, 2 public + 2 private subnet, S3 gateway endpoint, SG cho Spark và IoT
│   ├── gateway-iot/  IoT thing + chứng chỉ từ CSR, IoT Policy theo ThingName, VPC destination, 3 rule Kafka, error action S3
│   └── spark-ec2/    role, upload app.tar.gz, EC2 chạy S1/S2/B1/B2 + web (user data scripts/spark-ec2.sh)
└── scripts/
    ├── install-terraform.sh  Terraform 1.9.8 vào ~/bin
    ├── make-csr.sh           private key + CSR cho từng gateway (private key không vào state)
    ├── spark-ec2.sh          boot đầu của EC2 Spark: Docker, code, .env, tạo topic MSK, compose up
    └── kafka-ec2.sh          boot đầu của EC2 Kafka: CA + chứng chỉ, SCRAM, listener SASL_SSL/PLAINTEXT, topic
```

| | `kafka-ec2` | `msk` |
|---|---|---|
| IoT Core → Kafka | `SASL_SSL` 9094. CA riêng; IoT đọc truststore JKS từ Secrets Manager | SASL/SCRAM 9096. Secret `AmazonMSK_agristream_iot` mã hóa bằng KMS riêng |
| Spark, web → Kafka | `PLAINTEXT` 9092, chỉ mở cho SG của Spark | IAM 9098, dùng instance role |
| Prefix S3 mặc định | `exp-kafka-ec2` | `exp-msk` |
| VPC mặc định | `10.41.0.0/16` | `10.40.0.0/16` |

Quy ước:

- Dùng state local (`terraform.tfstate` nằm trong thư mục root, dưới `~` của CloudShell). Đặt `TF_DATA_DIR=/tmp/tf-<arch>` (do `activate.sh` làm) để plugin không chiếm thư mục home.
- Không cần `tfvars`. Mọi biến đều có giá trị mặc định chạy được và có `validation`. Muốn đổi thì dùng `-var`, ví dụ `tf apply -var lakehouse_prefix=exp-msk-02`.
- Bucket lakehouse không do Terraform quản lý (vì đang chứa dữ liệu), chỉ được tham chiếu. `destroy` không xóa `exp-*`, `artifacts/`, `iot-errors/`.
- Không chạy hai root cùng lúc, vì cả hai dùng chung IoT thing.
- Cần thay một tài nguyên hỏng mà không phải destroy toàn bộ thì dùng `tf apply -replace=<địa chỉ>`, ví dụ `-replace=module.spark.aws_instance.spark`.
- Nếu `apply` bị ngắt (CloudShell mất kết nối) khi đang tạo MSK cluster, đợi cluster `ACTIVE` rồi `tf import aws_msk_cluster.main <ARN>` và chạy lại `tf apply`.
- Output `dashboard_tunnel` là lệnh Session Manager để mở dashboard trên máy mình (`http://localhost:8000`).
