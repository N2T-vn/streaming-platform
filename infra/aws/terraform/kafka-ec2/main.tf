# Architecture 2: IoT Core -> Apache Kafka (KRaft, one node) on EC2 -> Spark on EC2 -> Delta Lake on S3.
# IoT Core's Kafka action accepts only SSL or SASL_SSL, so the broker has two listeners:
#   IOT      :9094 SASL_SSL + SCRAM-SHA-512. The certificate comes from a CA made on the instance;
#            IoT Core reads the CA as a JKS truststore from Secrets Manager.
#   INTERNAL :9092 PLAINTEXT for Spark and the web backend, open only to the Spark security group.
# scripts/kafka-ec2.sh does the broker setup at first boot and uploads the truststore.

locals {
  name         = "agristream-kafka-ec2"
  account_id   = data.aws_caller_identity.current.account_id
  code_package = var.code_package != "" ? pathexpand(var.code_package) : abspath("${path.root}/../../../../app.tar.gz")
}

resource "aws_security_group" "broker" {
  name        = "${local.name}-broker"
  description = "Kafka EC2 broker"
  vpc_id      = module.network.vpc_id

  ingress {
    description     = "IoT Core rule action, SASL_SSL listener"
    from_port       = 9094
    to_port         = 9094
    protocol        = "tcp"
    security_groups = [module.network.iot_sg_id]
  }
  ingress {
    description     = "Spark and web backend, PLAINTEXT inside the VPC"
    from_port       = 9092
    to_port         = 9092
    protocol        = "tcp"
    security_groups = [module.network.spark_sg_id]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = { Name = "${local.name}-broker" }
}

resource "random_password" "scram" {
  length  = 32
  special = false
}

# The truststore only contains the CA certificate (public); its password guards integrity.
resource "random_password" "truststore" {
  length  = 20
  special = false
}

resource "aws_secretsmanager_secret" "scram" {
  name                    = "agristream/kafka-ec2/iot-scram"
  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "scram" {
  secret_id     = aws_secretsmanager_secret.scram.id
  secret_string = jsonencode({ username = "iot", password = random_password.scram.result })
}

# Value written by the Kafka instance at boot (put-secret-value --secret-binary), not by Terraform.
resource "aws_secretsmanager_secret" "truststore" {
  name                    = "agristream/kafka-ec2/truststore"
  recovery_window_in_days = 0
}

data "aws_iam_policy_document" "ec2_trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "kafka" {
  name               = "${local.name}-broker"
  assume_role_policy = data.aws_iam_policy_document.ec2_trust.json
}

resource "aws_iam_role_policy_attachment" "kafka_ssm" {
  role       = aws_iam_role.kafka.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "kafka_secrets" {
  name = "kafka-secrets"
  role = aws_iam_role.kafka.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "ReadScram", Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = aws_secretsmanager_secret.scram.arn },
      { Sid = "WriteTruststore", Effect = "Allow", Action = "secretsmanager:PutSecretValue", Resource = aws_secretsmanager_secret.truststore.arn },
    ]
  })
}

resource "aws_iam_instance_profile" "kafka" {
  name = "${local.name}-broker"
  role = aws_iam_role.kafka.name
}

resource "aws_instance" "kafka" {
  ami                    = data.aws_ssm_parameter.al2023.insecure_value
  instance_type          = var.kafka_instance_type
  subnet_id              = module.network.public_subnet_ids[0]
  vpc_security_group_ids = [aws_security_group.broker.id]
  iam_instance_profile   = aws_iam_instance_profile.kafka.name
  monitoring             = var.detailed_monitoring

  user_data = join("\n", [
    "#!/bin/bash",
    "mkdir -p /etc/agristream && cat > /etc/agristream/kafka.env <<'EOF'",
    "AWS_REGION=${var.region}",
    "KAFKA_VERSION=${var.kafka_version}",
    "SCRAM_SECRET_ID=${aws_secretsmanager_secret.scram.name}",
    "TRUSTSTORE_SECRET_ID=${aws_secretsmanager_secret.truststore.name}",
    "TRUSTSTORE_PASSWORD=${random_password.truststore.result}",
    "TOPICS='${var.topics}'",
    "TOPIC_RETENTION_MS=604800000",
    "EOF",
    file("${path.module}/../scripts/kafka-ec2.sh"),
  ])
  user_data_replace_on_change = true

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  root_block_device {
    volume_size = var.kafka_volume_gb
    volume_type = "gp3"
    encrypted   = true
  }
  tags = { Name = "${local.name}-broker" }

  depends_on = [aws_secretsmanager_secret_version.scram, aws_iam_role_policy.kafka_secrets, aws_iam_role_policy_attachment.kafka_ssm]
}

module "gateway_iot" {
  source                 = "../modules/gateway-iot"
  name                   = local.name
  region                 = var.region
  account_id             = local.account_id
  farms                  = var.farms
  cert_dir               = pathexpand(var.cert_dir)
  vpc_id                 = module.network.vpc_id
  subnet_ids             = module.network.private_subnet_ids
  security_group_id      = module.network.iot_sg_id
  bucket                 = data.aws_s3_bucket.lakehouse.id
  bootstrap_servers      = "${aws_instance.kafka.private_dns}:9094"
  scram_secret_name      = aws_secretsmanager_secret.scram.name
  secret_arns            = [aws_secretsmanager_secret.scram.arn, aws_secretsmanager_secret.truststore.arn]
  truststore_secret_name = aws_secretsmanager_secret.truststore.name
  truststore_password    = random_password.truststore.result
  description_suffix     = "Apache Kafka on EC2"
}

module "spark" {
  source              = "../modules/spark-ec2"
  name                = local.name
  region              = var.region
  account_id          = local.account_id
  bucket              = data.aws_s3_bucket.lakehouse.id
  subnet_id           = module.network.public_subnet_ids[0]
  security_group_id   = module.network.spark_sg_id
  ami_id              = data.aws_ssm_parameter.al2023.insecure_value
  instance_type       = var.spark_instance_type
  volume_gb           = var.spark_volume_gb
  detailed_monitoring = var.detailed_monitoring
  code_package        = local.code_package
  broker              = "kafka-ec2"
  bootstrap_servers   = "${aws_instance.kafka.private_ip}:9092"
  kafka_auth          = "none"
  lakehouse_prefix    = var.lakehouse_prefix
  region_min_farms    = var.region_min_farms
  topics              = var.topics
  create_topics       = false
  start_pipeline      = var.start_pipeline
}
