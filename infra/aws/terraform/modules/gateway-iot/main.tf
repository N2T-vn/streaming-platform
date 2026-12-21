# IoT Core side of the pipeline, shared by both architectures:
#   - one thing per farm gateway, certificate signed from a CSR (the private key never reaches
#     Terraform state), a policy limiting each gateway to agristream/<its own thing name>/*;
#   - a VPC destination in the private subnets and one rule per stream that adds provenance
#     fields (ingest_client_id, iot_received_at_ms) and writes to the Kafka topic of the same name;
#   - an error action that stores undeliverable messages in s3://<bucket>/iot-errors/.

terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
    local = {
      source = "hashicorp/local"
    }
    time = {
      source = "hashicorp/time"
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

variable "farms" {
  description = "Farm IDs; each is an IoT thing name and the MQTT client ID of its gateway."
  type        = list(string)
}

variable "cert_dir" {
  description = "Directory holding <farm>.csr; <farm>.cert.pem is written back here."
  type        = string
}

variable "vpc_id" {
  description = "VPC of the Kafka broker."
  type        = string
}

variable "subnet_ids" {
  description = "Private subnets for the VPC destination ENIs."
  type        = list(string)
}

variable "security_group_id" {
  description = "Security group of the VPC destination ENIs."
  type        = string
}

variable "bucket" {
  description = "Lakehouse bucket name (error action target)."
  type        = string
}

variable "bootstrap_servers" {
  description = "Kafka bootstrap string the rule action connects to (SASL_SSL listener)."
  type        = string
}

variable "scram_secret_name" {
  description = "Secrets Manager secret (JSON with username, password) of the SCRAM user."
  type        = string
}

variable "secret_arns" {
  description = "Secrets the rule action may read (SCRAM, and truststore for a self-managed broker)."
  type        = list(string)
}

variable "kms_key_arns" {
  description = "Customer managed KMS keys that encrypt those secrets (MSK SCRAM secret)."
  type        = list(string)
  default     = []
}

variable "truststore_secret_name" {
  description = "Secret holding the JKS truststore (SecretBinary) for a broker with a private CA; empty for MSK (Amazon-trusted certificates)."
  type        = string
  default     = ""
}

variable "truststore_password" {
  description = "Password of that truststore."
  type        = string
  default     = ""
  sensitive   = true
}

variable "description_suffix" {
  description = "Shown in the rule descriptions, e.g. the broker type."
  type        = string
}

locals {
  safe_name = replace(var.name, "-", "_")
  # Kafka key per input topic (docs/data-contract.md): same partitioning as the local generator.
  streams = {
    "soil-readings"    = { rule = "soil_readings", key = "$${block_id}" }
    "weather-readings" = { rule = "weather_readings", key = "$${farm_id}" }
    "farm-activities"  = { rule = "farm_activities", key = "$${block_id}" }
  }
  role_arn = aws_iam_role.iot_kafka.arn
  # get_secret(secretId, secretType, key, roleArn) is evaluated by IoT Core at run time.
  scram_properties = {
    "bootstrap.servers"   = var.bootstrap_servers
    "security.protocol"   = "SASL_SSL"
    "sasl.mechanism"      = "SCRAM-SHA-512"
    "sasl.scram.username" = "$${get_secret('${var.scram_secret_name}', 'SecretString', 'username', '${local.role_arn}')}"
    "sasl.scram.password" = "$${get_secret('${var.scram_secret_name}', 'SecretString', 'password', '${local.role_arn}')}"
    "acks"                = "all"
  }
  truststore_properties = var.truststore_secret_name == "" ? {} : {
    "ssl.truststore"          = "$${get_secret('${var.truststore_secret_name}', 'SecretBinary', '${local.role_arn}')}"
    "ssl.truststore.password" = var.truststore_password
  }
  client_properties = merge(local.scram_properties, local.truststore_properties)
}

# --- gateways -----------------------------------------------------------------------------------
resource "aws_iot_policy" "gateway" {
  name = "${var.name}-gateway"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = "iot:Connect"
        Resource  = "arn:aws:iot:${var.region}:${var.account_id}:client/$${iot:Connection.Thing.ThingName}"
        Condition = { Bool = { "iot:Connection.Thing.IsAttached" = "true" } }
      },
      {
        Effect   = "Allow"
        Action   = "iot:Publish"
        Resource = "arn:aws:iot:${var.region}:${var.account_id}:topic/agristream/$${iot:Connection.Thing.ThingName}/*"
      },
    ]
  })
}

resource "aws_iot_thing" "gateway" {
  for_each = toset(var.farms)
  name     = each.key
}

resource "aws_iot_certificate" "gateway" {
  for_each = toset(var.farms)
  csr      = file("${var.cert_dir}/${each.key}.csr")
  active   = true
}

resource "aws_iot_thing_principal_attachment" "gateway" {
  for_each  = toset(var.farms)
  thing     = aws_iot_thing.gateway[each.key].name
  principal = aws_iot_certificate.gateway[each.key].arn
}

resource "aws_iot_policy_attachment" "gateway" {
  for_each = toset(var.farms)
  policy   = aws_iot_policy.gateway.name
  target   = aws_iot_certificate.gateway[each.key].arn
}

# Signed certificates next to the private keys, in the file names the generator expects.
resource "local_file" "gateway_cert" {
  for_each        = toset(var.farms)
  filename        = "${var.cert_dir}/${each.key}.cert.pem"
  content         = aws_iot_certificate.gateway[each.key].certificate_pem
  file_permission = "0644"
}

# --- role used by the VPC destination, get_secret and the error action -------------------------
data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["iot.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "iot_kafka" {
  name               = "${var.name}-iot-kafka"
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

data "aws_iam_policy_document" "iot_kafka" {
  statement {
    sid = "VpcDestinationNetworkInterfaces"
    actions = [
      "ec2:CreateNetworkInterface", "ec2:DescribeNetworkInterfaces", "ec2:CreateNetworkInterfacePermission",
      "ec2:DeleteNetworkInterface", "ec2:DescribeSubnets", "ec2:DescribeVpcs", "ec2:DescribeVpcAttribute",
      "ec2:DescribeSecurityGroups",
    ]
    resources = ["*"]
  }
  statement {
    sid       = "TagDestinationNetworkInterfaces"
    actions   = ["ec2:CreateTags"]
    resources = ["*"]
    condition {
      test     = "StringEquals"
      variable = "ec2:CreateAction"
      values   = ["CreateNetworkInterface"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:RequestTag/VPCDestinationENI"
      values   = ["true"]
    }
  }
  statement {
    sid       = "ReadKafkaSecrets"
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = var.secret_arns
  }
  dynamic "statement" {
    for_each = length(var.kms_key_arns) > 0 ? [1] : []
    content {
      sid       = "DecryptSecrets"
      actions   = ["kms:Decrypt"]
      resources = var.kms_key_arns
    }
  }
  statement {
    sid       = "ErrorActionToS3"
    actions   = ["s3:PutObject"]
    resources = ["arn:aws:s3:::${var.bucket}/iot-errors/*"]
  }
}

resource "aws_iam_role_policy" "iot_kafka" {
  name   = "vpc-destination-and-secrets"
  role   = aws_iam_role.iot_kafka.id
  policy = data.aws_iam_policy_document.iot_kafka.json
}

# IAM changes take a few seconds to reach IoT Core; creating the destination at once can fail.
resource "time_sleep" "iot_role" {
  create_duration = "20s"
  triggers        = { policy = aws_iam_role_policy.iot_kafka.policy }
}

# --- rules ----------------------------------------------------------------------------------------
resource "aws_iot_topic_rule_destination" "kafka" {
  vpc_configuration {
    role_arn        = aws_iam_role.iot_kafka.arn
    vpc_id          = var.vpc_id
    subnet_ids      = var.subnet_ids
    security_groups = [var.security_group_id]
  }
  depends_on = [time_sleep.iot_role]
}

resource "aws_iot_topic_rule" "stream" {
  for_each    = local.streams
  name        = "${local.safe_name}_${each.value.rule}"
  description = "agristream/+/${each.key} to Kafka topic ${each.key} (${var.description_suffix})"
  enabled     = true
  sql_version = "2016-03-23"
  sql         = "SELECT *, clientid() AS ingest_client_id, timestamp() AS iot_received_at_ms FROM 'agristream/+/${each.key}'"

  kafka {
    destination_arn   = aws_iot_topic_rule_destination.kafka.arn
    topic             = each.key
    key               = each.value.key
    client_properties = local.client_properties
  }

  error_action {
    s3 {
      bucket_name = var.bucket
      key         = "iot-errors/${each.key}/$${timestamp()}-$${newuuid()}.json"
      role_arn    = aws_iam_role.iot_kafka.arn
    }
  }
}

output "rule_names" {
  value = [for rule in aws_iot_topic_rule.stream : rule.name]
}

output "destination_arn" {
  value = aws_iot_topic_rule_destination.kafka.arn
}

output "thing_names" {
  value = [for thing in aws_iot_thing.gateway : thing.name]
}
