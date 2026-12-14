terraform {
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 5.100" }
    archive = { source = "hashicorp/archive", version = "~> 2.7" }
  }
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile
  default_tags {
    tags = { Project = "cluj-traffic" }
  }
}

variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

variable "aws_profile" {
  description = "Local AWS CLI profile; null uses the default credential chain."
  type        = string
  default     = null
}

variable "running" {
  description = "Set to false to stop the Kafka instance and the generator schedule."
  type        = bool
  default     = true
}

variable "fleet_size" {
  description = "Number of simulated cars; each publishes one event per minute."
  type        = number
  default     = 1000
}

locals {
  topic   = "cluj-traffic-events"
  brokers = "${aws_eip.kafka.public_ip}:9092"
}

output "kafka_brokers" {
  value = local.brokers
}

output "kafka_topic" {
  value = local.topic
}
