# Architecture 1: IoT Core -> Amazon MSK Provisioned (2 brokers) -> Spark on EC2 -> Delta Lake on S3.
#   - IoT Core writes with SASL/SCRAM over TLS (port 9096); the SCRAM secret must be named
#     AmazonMSK_* and encrypted with a customer managed KMS key.
#   - Spark and the web backend use IAM auth (port 9098) with the EC2 instance role.

locals {
  name             = "agristream-msk"
  account_id       = data.aws_caller_identity.current.account_id
  msk_cluster_name = "agristream-msk"
  code_package     = var.code_package != "" ? pathexpand(var.code_package) : abspath("${path.root}/../../../../app.tar.gz")
}

resource "aws_security_group" "broker" {
  name        = "${local.name}-broker"
  description = "MSK brokers"
  vpc_id      = module.network.vpc_id

  ingress {
    description     = "IoT Core rule action, SASL SCRAM"
    from_port       = 9096
    to_port         = 9096
    protocol        = "tcp"
    security_groups = [module.network.iot_sg_id]
  }
  ingress {
    description     = "Spark and web backend, IAM auth"
    from_port       = 9098
    to_port         = 9098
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

resource "aws_kms_key" "scram" {
  description             = "${local.name}: MSK SCRAM secret"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

resource "aws_kms_alias" "scram" {
  name          = "alias/${local.name}-scram"
  target_key_id = aws_kms_key.scram.key_id
}

resource "random_password" "scram" {
  length  = 32
  special = false
}

resource "aws_secretsmanager_secret" "scram" {
  name                    = "AmazonMSK_agristream_iot"
  kms_key_id              = aws_kms_key.scram.arn
  recovery_window_in_days = 0 # delete at once on destroy, so the name can be reused
}

resource "aws_secretsmanager_secret_version" "scram" {
  secret_id     = aws_secretsmanager_secret.scram.id
  secret_string = jsonencode({ username = "iot", password = random_password.scram.result })
}

data "aws_iam_policy_document" "scram_secret" {
  statement {
    sid       = "AWSKafkaResourcePolicy"
    actions   = ["secretsmanager:getSecretValue"]
    resources = [aws_secretsmanager_secret.scram.arn]
    principals {
      type        = "Service"
      identifiers = ["kafka.amazonaws.com"]
    }
  }
}

resource "aws_secretsmanager_secret_policy" "scram" {
  secret_arn = aws_secretsmanager_secret.scram.arn
  policy     = data.aws_iam_policy_document.scram_secret.json
}

resource "aws_msk_configuration" "main" {
  # Version in the name: a version change replaces the configuration without a name clash.
  name           = "${local.name}-config-${replace(var.msk_kafka_version, ".", "-")}"
  kafka_versions = [var.msk_kafka_version]
  # Same values as infra/aws/msk-cluster-config.properties.
  server_properties = <<-PROPERTIES
    auto.create.topics.enable=false
    default.replication.factor=2
    min.insync.replicas=1
    num.partitions=3
    log.retention.hours=168
  PROPERTIES
}

resource "aws_msk_cluster" "main" {
  cluster_name           = local.msk_cluster_name
  kafka_version          = var.msk_kafka_version
  number_of_broker_nodes = 2

  broker_node_group_info {
    instance_type   = var.msk_instance_type
    client_subnets  = module.network.private_subnet_ids
    security_groups = [aws_security_group.broker.id]
    storage_info {
      ebs_storage_info {
        volume_size = var.msk_volume_gb
      }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  client_authentication {
    unauthenticated = false
    sasl {
      iam   = true
      scram = true
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  timeouts {
    create = "90m"
    update = "90m"
    delete = "90m"
  }
}

resource "aws_msk_scram_secret_association" "iot" {
  cluster_arn     = aws_msk_cluster.main.arn
  secret_arn_list = [aws_secretsmanager_secret.scram.arn]
  depends_on      = [aws_secretsmanager_secret_version.scram, aws_secretsmanager_secret_policy.scram]
}

module "gateway_iot" {
  source             = "../modules/gateway-iot"
  name               = local.name
  region             = var.region
  account_id         = local.account_id
  farms              = var.farms
  cert_dir           = pathexpand(var.cert_dir)
  vpc_id             = module.network.vpc_id
  subnet_ids         = module.network.private_subnet_ids
  security_group_id  = module.network.iot_sg_id
  bucket             = data.aws_s3_bucket.lakehouse.id
  bootstrap_servers  = aws_msk_cluster.main.bootstrap_brokers_sasl_scram
  scram_secret_name  = aws_secretsmanager_secret.scram.name
  secret_arns        = [aws_secretsmanager_secret.scram.arn]
  kms_key_arns       = [aws_kms_key.scram.arn]
  description_suffix = "Amazon MSK"
  depends_on         = [aws_msk_scram_secret_association.iot]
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
  broker              = "msk"
  bootstrap_servers   = aws_msk_cluster.main.bootstrap_brokers_sasl_iam
  kafka_auth          = "iam"
  msk_cluster_name    = local.msk_cluster_name
  lakehouse_prefix    = var.lakehouse_prefix
  region_min_farms    = var.region_min_farms
  topics              = var.topics
  create_topics       = true
  start_pipeline      = var.start_pipeline
}
