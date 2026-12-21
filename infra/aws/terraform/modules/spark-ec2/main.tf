# Spark EC2: S1/S2/B1/B2 and the web dashboard (Docker Compose). At first boot
# scripts/spark-ec2.sh installs Docker, unpacks the code package from S3, writes .env for the
# broker, creates the MSK topics if asked and starts the containers, then writes
# /opt/agristream/boot-done (checked by cloudbench before a run).

terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
  }
}

variable "name" {
  description = "Name prefix of every resource."
  type        = string
}

variable "region" {
  description = "AWS region."
  type        = string
}

variable "account_id" {
  description = "AWS account ID."
  type        = string
}

variable "bucket" {
  description = "Lakehouse bucket name."
  type        = string
}

variable "subnet_id" {
  description = "Public subnet of the instance."
  type        = string
}

variable "security_group_id" {
  description = "Security group of the instance."
  type        = string
}

variable "ami_id" {
  description = "Amazon Linux 2023 x86_64 AMI."
  type        = string
}

variable "instance_type" {
  description = "EC2 instance type."
  type        = string
}

variable "volume_gb" {
  description = "Root volume size."
  type        = number
}

variable "detailed_monitoring" {
  description = "1-minute EC2 metrics in CloudWatch."
  type        = bool
}

variable "code_package" {
  description = "Path of app.tar.gz (repository code for the instance)."
  type        = string
}

variable "broker" {
  description = "msk or kafka-ec2 (written to .env and logs)."
  type        = string
}

variable "bootstrap_servers" {
  description = "Kafka bootstrap string for Spark and the web backend."
  type        = string
}

variable "kafka_auth" {
  description = "KAFKA_AUTH of the containers: iam (MSK) or none (PLAINTEXT listener inside the VPC)."
  type        = string
}

variable "msk_cluster_name" {
  description = "MSK cluster the instance role may use with IAM auth; empty for kafka-ec2."
  type        = string
  default     = ""
}

variable "lakehouse_prefix" {
  description = "LAKEHOUSE_PREFIX (exp-*)."
  type        = string
}

variable "region_min_farms" {
  description = "REGION_MIN_FARMS of job B2."
  type        = number
}

variable "topics" {
  description = "TOPICS (name:partitions ...)."
  type        = string
}

variable "create_topics" {
  description = "Create the topics from this instance at boot (MSK)."
  type        = bool
}

variable "start_pipeline" {
  description = "Start the containers at boot."
  type        = bool
}

locals {
  use_msk  = var.msk_cluster_name != ""
  code_key = "artifacts/${var.name}-app-${substr(filemd5(var.code_package), 0, 12)}.tar.gz"
}

resource "aws_s3_object" "code" {
  bucket      = var.bucket
  key         = local.code_key
  source      = var.code_package
  source_hash = filemd5(var.code_package)
}

data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "spark" {
  name               = "${var.name}-spark-ec2"
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.spark.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# Same scope as infra/aws/iam-policy-spark-ec2.json.
data "aws_iam_policy_document" "spark" {
  statement {
    sid       = "BucketLocation"
    actions   = ["s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${var.bucket}"]
  }
  statement {
    sid       = "ListExperimentPrefixes"
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::${var.bucket}"]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["", "exp-*", "artifacts", "artifacts/*"]
    }
  }
  statement {
    sid       = "ReadWriteExperimentPrefixes"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["arn:aws:s3:::${var.bucket}/exp-*"]
  }
  statement {
    sid       = "ReadCodeArtifacts"
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::${var.bucket}/artifacts/*"]
  }
  dynamic "statement" {
    for_each = local.use_msk ? [1] : []
    content {
      sid       = "MskCluster"
      actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"]
      resources = ["arn:aws:kafka:${var.region}:${var.account_id}:cluster/${var.msk_cluster_name}/*"]
    }
  }
  dynamic "statement" {
    for_each = local.use_msk ? [1] : []
    content {
      sid       = "MskTopics"
      actions   = ["kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic", "kafka-cluster:ReadData", "kafka-cluster:WriteData"]
      resources = ["arn:aws:kafka:${var.region}:${var.account_id}:topic/${var.msk_cluster_name}/*"]
    }
  }
  dynamic "statement" {
    for_each = local.use_msk ? [1] : []
    content {
      sid       = "MskConsumerGroups"
      actions   = ["kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
      resources = ["arn:aws:kafka:${var.region}:${var.account_id}:group/${var.msk_cluster_name}/*"]
    }
  }
}

resource "aws_iam_role_policy" "spark" {
  name   = "lakehouse-and-kafka"
  role   = aws_iam_role.spark.id
  policy = data.aws_iam_policy_document.spark.json
}

resource "aws_iam_instance_profile" "spark" {
  name = "${var.name}-spark-ec2"
  role = aws_iam_role.spark.name
}

resource "aws_instance" "spark" {
  ami                    = var.ami_id
  instance_type          = var.instance_type
  subnet_id              = var.subnet_id
  vpc_security_group_ids = [var.security_group_id]
  iam_instance_profile   = aws_iam_instance_profile.spark.name
  monitoring             = var.detailed_monitoring

  user_data = join("\n", [
    "#!/bin/bash",
    "mkdir -p /etc/agristream && cat > /etc/agristream/deploy.env <<'EOF'",
    "AWS_REGION=${var.region}",
    "BUCKET=${var.bucket}",
    "CODE_KEY=${aws_s3_object.code.key}",
    "BROKER=${var.broker}",
    "BOOTSTRAP=${var.bootstrap_servers}",
    "KAFKA_AUTH=${var.kafka_auth}",
    "LAKEHOUSE_PREFIX=${var.lakehouse_prefix}",
    "REGION_MIN_FARMS=${var.region_min_farms}",
    "TOPICS='${var.topics}'",
    "CREATE_TOPICS=${var.create_topics}",
    "START_PIPELINE=${var.start_pipeline}",
    "EOF",
    file("${path.module}/../../scripts/spark-ec2.sh"),
  ])
  user_data_replace_on_change = true

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # containers reach the instance role through IMDSv2
  }
  root_block_device {
    volume_size = var.volume_gb
    volume_type = "gp3"
    encrypted   = true
  }
  tags = { Name = "${var.name}-spark" }

  depends_on = [aws_iam_role_policy.spark, aws_iam_role_policy_attachment.ssm]
}

output "instance_id" {
  value = aws_instance.spark.id
}

output "code_key" {
  value = aws_s3_object.code.key
}
