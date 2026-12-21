terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
    time = {
      source  = "hashicorp/time"
      version = "~> 0.12"
    }
  }
  # Local state (terraform.tfstate in this folder, under ~ in CloudShell, so it survives restarts).
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project      = "agristream"
      Architecture = "kafka-ec2"
      ManagedBy    = "terraform"
    }
  }
}
