variable "region" {
  description = "AWS region of every resource."
  type        = string
  default     = "ap-southeast-1"
  validation {
    condition     = can(regex("^[a-z]{2}-[a-z]+-[0-9]$", var.region))
    error_message = "region must look like ap-southeast-1."
  }
}

variable "lakehouse_bucket" {
  description = "Existing lakehouse bucket (not managed here). Spark writes under lakehouse_prefix, IoT errors go to iot-errors/, code to artifacts/."
  type        = string
  default     = "agristream-lakehouse-hcmut"
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.lakehouse_bucket)) && !strcontains(var.lakehouse_bucket, "CHANGE-ME")
    error_message = "lakehouse_bucket must be a real S3 bucket name."
  }
}

variable "lakehouse_prefix" {
  description = "LAKEHOUSE_PREFIX of this deployment (must start with exp-). Use a new prefix for a fresh comparison: S1 checkpoints hold Kafka offsets of one broker."
  type        = string
  default     = "exp-kafka-ec2"
  validation {
    condition     = can(regex("^exp-[a-z0-9-]+$", var.lakehouse_prefix))
    error_message = "lakehouse_prefix must look like exp-<lowercase letters, digits, dashes>."
  }
}

variable "farms" {
  description = "Farm gateways, one IoT thing each (thing name = MQTT client ID = farm_id)."
  type        = list(string)
  default     = ["DT-TMU-01", "DT-CLA-02"]
  validation {
    condition     = length(var.farms) > 0 && alltrue([for farm in var.farms : can(regex("^[A-Z]{2}-[A-Z]{3}-[0-9]{2}$", farm))])
    error_message = "farms must be farm IDs like DT-TMU-01."
  }
}

variable "cert_dir" {
  description = "Directory with <farm>.csr from scripts/make-csr.sh; signed certificates are written back here."
  type        = string
  default     = "~/agristream-certs"
  validation {
    condition     = length(var.cert_dir) > 0
    error_message = "cert_dir must not be empty."
  }
}

variable "code_package" {
  description = "app.tar.gz with the repository code for the Spark EC2; empty = app.tar.gz at the bundle root."
  type        = string
  default     = ""
  validation {
    condition     = var.code_package == "" || endswith(var.code_package, ".tar.gz")
    error_message = "code_package must be a .tar.gz file."
  }
}

variable "vpc_cidr" {
  description = "CIDR of the new VPC (/16)."
  type        = string
  default     = "10.41.0.0/16"
  validation {
    condition     = can(cidrnetmask(var.vpc_cidr)) && endswith(var.vpc_cidr, "/16")
    error_message = "vpc_cidr must be a /16 CIDR."
  }
}

variable "spark_instance_type" {
  description = "EC2 running S1, S2, B1, B2 and the web dashboard (four Spark drivers of 1 GB)."
  type        = string
  default     = "t3.large"
  validation {
    condition     = contains(["t3.large", "t3.xlarge", "m5.large", "m5.xlarge", "m6i.large", "m6i.xlarge"], var.spark_instance_type)
    error_message = "spark_instance_type needs at least 8 GB RAM, x86_64: t3.large, t3.xlarge, m5.large, m5.xlarge, m6i.large or m6i.xlarge."
  }
}

variable "spark_volume_gb" {
  description = "Root volume of the Spark EC2 (Docker images take about 6 GB)."
  type        = number
  default     = 30
  validation {
    condition     = var.spark_volume_gb >= 20 && var.spark_volume_gb <= 200
    error_message = "spark_volume_gb must be between 20 and 200."
  }
}

variable "detailed_monitoring" {
  description = "1-minute EC2 CloudWatch metrics (small extra cost) so short runs have CPU data."
  type        = bool
  default     = true
}

variable "topics" {
  description = "Input topics as name:partitions (same format as TOPICS in .env)."
  type        = string
  default     = "soil-readings:6 weather-readings:3 farm-activities:3"
  validation {
    condition     = alltrue([for entry in split(" ", var.topics) : can(regex("^[a-z-]+:[0-9]+$", entry))])
    error_message = "topics must look like \"soil-readings:6 weather-readings:3 farm-activities:3\"."
  }
}

variable "region_min_farms" {
  description = "REGION_MIN_FARMS of job B2; the demo has two farms with sensors, so 2 shows every regional figure."
  type        = number
  default     = 2
  validation {
    condition     = var.region_min_farms >= 1 && var.region_min_farms <= 10
    error_message = "region_min_farms must be between 1 and 10."
  }
}

variable "start_pipeline" {
  description = "Start S1/S2/B1/B2 and the web dashboard at boot; false only installs Docker and unpacks the code."
  type        = bool
  default     = true
}

variable "budget_email" {
  description = "E-mail for a monthly AWS Budgets alert at 50 % and 100 %; empty = no budget."
  type        = string
  default     = ""
  validation {
    condition     = var.budget_email == "" || can(regex("^[^@ ]+@[^@ ]+\\.[^@ ]+$", var.budget_email))
    error_message = "budget_email must be empty or an e-mail address."
  }
}

variable "budget_usd" {
  description = "Monthly budget in USD."
  type        = number
  default     = 20
  validation {
    condition     = var.budget_usd > 0
    error_message = "budget_usd must be positive."
  }
}

variable "kafka_instance_type" {
  description = "EC2 running Apache Kafka (KRaft, one node)."
  type        = string
  default     = "t3.small"
  validation {
    condition     = contains(["t3.small", "t3.medium", "t3.large", "m5.large"], var.kafka_instance_type)
    error_message = "kafka_instance_type must be t3.small, t3.medium, t3.large or m5.large (the heap is 768 MB; at least 2 GB RAM)."
  }
}

variable "kafka_version" {
  description = "Apache Kafka release installed from archive.apache.org (Scala 2.13 build)."
  type        = string
  default     = "3.9.0"
  validation {
    condition     = can(regex("^3\\.[5-9]\\.[0-9]+$", var.kafka_version))
    error_message = "kafka_version must be a 3.x release from 3.5 on (KRaft with --add-scram)."
  }
}

variable "kafka_volume_gb" {
  description = "Root volume of the Kafka EC2 (log segments live there)."
  type        = number
  default     = 20
  validation {
    condition     = var.kafka_volume_gb >= 10 && var.kafka_volume_gb <= 500
    error_message = "kafka_volume_gb must be between 10 and 500."
  }
}
