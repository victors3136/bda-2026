terraform {
  required_version = ">= 1.5.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100.0"
    }
  }
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile
  default_tags {
    tags = merge(var.tags, { Project = var.project_name, ManagedBy = "Terraform" })
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
data "aws_availability_zones" "available" {
  state = "available"
  filter {
    name   = "zone-type"
    values = ["availability-zone"]
  }
}

locals {
  azs          = slice(data.aws_availability_zones.available.names, 0, 2)
  dataset_path = abspath("${path.module}/${var.dataset_snapshot_path}")
  package_dir  = abspath("${path.module}/${var.lambda_package_directory}")
  # A known address at plan time avoids provider 5.x unknown-endpoint mapping bugs.
  kafka_private_ip = cidrhost(cidrsubnet(var.vpc_cidr, 8, 0), 45)
  kafka_brokers    = "${local.kafka_private_ip}:9092"
  functions = {
    producer  = { suffix = "event-generator", memory = 256, timeout = 60 }
    ingestion = { suffix = "data-ingestion", memory = 512, timeout = 60 }
    topics    = { suffix = "topic-initializer", memory = 256, timeout = 600 }
  }
}