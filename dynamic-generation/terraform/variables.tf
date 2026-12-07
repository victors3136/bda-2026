variable "aws_region" {
  description = "AWS region for deploying the EventBridge + Lambda producer"
  type        = string
  default     = "eu-central-1" # Frankfurt (lowest latency to Cluj-Napoca)
}

variable "project_name" {
  description = "Prefix for created AWS resources"
  type        = string
  default     = "cluj-traffic"
}

variable "schedule_expression" {
  description = "EventBridge schedule rate (e.g. rate(1 minute))"
  type        = string
  default     = "rate(1 minute)"
}

variable "kafka_brokers" {
  description = "Comma-separated list of Kafka bootstrap servers (host:port)"
  type        = string
}

variable "kafka_topic" {
  description = "Target Kafka topic for traffic events"
  type        = string
  default     = "cluj-traffic-events"
}

variable "kafka_use_tls" {
  description = "Set to 'true' if connecting to TLS-enabled brokers (e.g. MSK)"
  type        = string
  default     = "true"
}

variable "kafka_username" {
  description = "Optional SASL/SCRAM username for managed Kafka"
  type        = string
  default     = ""
  sensitive   = true
}

variable "kafka_password" {
  description = "Optional SASL/SCRAM password for managed Kafka"
  type        = string
  default     = ""
  sensitive   = true
}

variable "producer_zip_path" {
  description = "Path to the compiled Go Lambda deployment zip"
  type        = string
  default     = "../handlers/producer.zip"
}