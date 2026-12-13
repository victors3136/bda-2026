# Consumers fetch this configuration separately; the first layer writes only to Kafka.
# URLs can contain secrets: SecureString and sensitive variables prevent display, but
# Terraform state still contains them. Use an encrypted backend for shared deployments.
resource "aws_ssm_parameter" "downstream" {
  name        = "/${var.project_name}/downstream/config"
  description = "Connection configuration for independently deployed Redis and Delta Lake consumers"
  type        = "SecureString"
  value = jsonencode({
    redis_url      = var.redis_url
    delta_lake_url = var.delta_lake_url
    kafka_brokers  = local.kafka_brokers
    kafka_topic    = var.kafka_enriched_topic
    kafka_auth     = "PLAINTEXT"
    aws_region     = var.aws_region
    schema_version = 1
  })
}