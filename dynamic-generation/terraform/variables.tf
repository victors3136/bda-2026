variable "aws_region" {
  description = "AWS region for the private EC2 Kafka demo."
  type        = string
  default     = "eu-central-1"
}

variable "project_name" {
  description = "Short lowercase prefix for AWS resources."
  type        = string
  default     = "cluj-traffic"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,23}$", var.project_name))
    error_message = "Use 3-24 lowercase letters, digits, or hyphens, starting with a letter."
  }
}

variable "aws_profile" {
  description = "Optional local AWS shared-config profile; null uses the standard AWS credential chain."
  type        = string
  default     = null
}

variable "schedule_expression" {
  description = "EventBridge rate/cron expression; minimum rate is one minute."
  type        = string
  default     = "rate(1 minute)"
  validation {
    condition     = can(regex("^(rate|cron)\\(.+\\)$", var.schedule_expression))
    error_message = "Provide an EventBridge rate(...) or cron(...) expression."
  }
}

variable "schedule_enabled" {
  description = "Enable simulated traffic generation after deployment."
  type        = bool
  default     = true
}

variable "demo_paused" {
  description = "Pause generation/ingestion, stop EC2, and remove billable interface endpoints while preserving data."
  type        = bool
  default     = false
}

variable "kafka_raw_topic" {
  description = "Topic containing raw simulated traffic events."
  type        = string
  default     = "cluj-traffic-raw"
  validation {
    condition     = can(regex("^[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}$", var.kafka_raw_topic))
    error_message = "Use a valid Kafka topic name of at most 249 characters."
  }
}

variable "kafka_enriched_topic" {
  description = "Output topic for independent batch and real-time consumers."
  type        = string
  default     = "cluj-traffic-events"
  validation {
    condition     = can(regex("^[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,248}$", var.kafka_enriched_topic))
    error_message = "Use a valid Kafka topic name of at most 249 characters."
  }
}

variable "kafka_partitions" {
  description = "Initial partition count per topic (existing topics are not mutated)."
  type        = number
  default     = 3
  validation {
    condition     = var.kafka_partitions >= 1 && var.kafka_partitions <= 6 && floor(var.kafka_partitions) == var.kafka_partitions
    error_message = "Partition count must be an integer from 1 to 6 for the demo's 12 GiB disk."
  }
}

variable "kafka_retention_hours" {
  description = "Initial raw/enriched topic retention; downstream storage is not yet implemented."
  type        = number
  default     = 24
  validation {
    condition     = var.kafka_retention_hours >= 1 && var.kafka_retention_hours <= 168 && floor(var.kafka_retention_hours) == var.kafka_retention_hours
    error_message = "Retention must be an integer from 1 to 168 hours."
  }
}

variable "events_per_invocation" {
  description = "Number of sampled roads/events per scheduled invocation."
  type        = number
  default     = 100
  validation {
    condition     = var.events_per_invocation >= 1 && var.events_per_invocation <= 1000 && floor(var.events_per_invocation) == var.events_per_invocation
    error_message = "Events per invocation must be an integer from 1 to 1000."
  }
}

variable "vpc_cidr" {
  description = "Private VPC IPv4 /16 block, divided into two /24 subnets."
  type        = string
  default     = "10.42.0.0/16"
  validation {
    condition     = can(cidrnetmask(var.vpc_cidr)) && can(regex("/16$", var.vpc_cidr))
    error_message = "Provide an IPv4 /16 CIDR."
  }
}

variable "dataset_snapshot_path" {
  description = "Prepared road JSON path, relative to the Terraform directory."
  type        = string
  default     = "../data/roads.json"
}

variable "lambda_package_directory" {
  description = "Directory containing producer.zip, ingestion.zip, and topics.zip, relative to Terraform."
  type        = string
  default     = "../handlers"
}

variable "force_destroy_dataset_bucket" {
  description = "Allow destroy to delete all versioned dataset objects. Keep false for non-disposable environments."
  type        = bool
  default     = false
}

variable "log_retention_days" {
  description = "CloudWatch retention in days."
  type        = number
  default     = 14
  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.log_retention_days)
    error_message = "Choose a supported CloudWatch log retention value."
  }
}

variable "alarm_action_arns" {
  description = "Existing SNS topic ARNs (or other supported alarm actions) for notifications."
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Additional resource tags."
  type        = map(string)
  default     = {}
}

variable "kafka_instance_type" {
  description = "Small x86-64 demo broker. Check Free-plan eligibility in the deployment account."
  type        = string
  default     = "t3.small"
  validation {
    condition     = contains(["t3.small", "t3.medium"], var.kafka_instance_type)
    error_message = "Use t3.small or t3.medium for the x86-64 demo artifacts."
  }
}

variable "kafka_archive_path" {
  description = "Verified Apache Kafka 3.9.1 tarball relative to the Terraform directory."
  type        = string
  default     = "../artifacts/kafka_2.13-3.9.1.tgz"
}

variable "java_archive_path" {
  description = "Verified Amazon Corretto 17 Linux x64 archive relative to Terraform."
  type        = string
  default     = "../artifacts/corretto17.tar.gz"
}

variable "redis_url" {
  description = "Optional Redis connection URI for the separately deployed consumer; stored in SSM, not used by ingestion. Supply credentials locally, never in chat."
  type        = string
  default     = ""
  sensitive   = true
  validation {
    condition     = var.redis_url == "" || can(regex("^rediss?://[^[:space:]]+$", var.redis_url))
    error_message = "Leave empty or supply a redis:// or rediss:// URI."
  }
}

variable "delta_lake_url" {
  description = "Optional Delta Lake table/storage URI for the separately deployed batch consumer; stored in SSM, not used by ingestion."
  type        = string
  default     = ""
  sensitive   = true
  validation {
    condition     = var.delta_lake_url == "" || can(regex("^[a-zA-Z][a-zA-Z0-9+.-]*://[^[:space:]]+$", var.delta_lake_url))
    error_message = "Leave empty or supply an absolute storage/service URI, such as s3://bucket/table."
  }
}