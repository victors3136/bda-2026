output "lambda_function_name" {
  description = "Scheduled traffic generator."
  value       = aws_lambda_function.pipeline["producer"].function_name
}

output "ingestion_function_name" {
  value = aws_lambda_function.pipeline["ingestion"].function_name
}

output "eventbridge_rule_arn" {
  value = aws_cloudwatch_event_rule.traffic_generator_schedule.arn
}

output "kafka_instance_id" {
  value = aws_instance.kafka.id
}

output "kafka_bootstrap_brokers" {
  description = "Private demo PLAINTEXT broker; never expose publicly."
  value       = local.kafka_brokers
}

output "kafka_topics" {
  value = { raw = var.kafka_raw_topic, enriched = var.kafka_enriched_topic }
}

output "dataset_snapshot" {
  value = { bucket = aws_s3_bucket.dataset.id, key = aws_s3_object.roads.key }
}

output "failure_queue_urls" {
  value = { for name, queue in aws_sqs_queue.failures : name => queue.url }
}

output "private_subnet_ids" {
  value = values(aws_subnet.private)[*].id
}

output "vpc_id" {
  value = aws_vpc.traffic.id
}

output "kafka_security_group_id" {
  value = aws_security_group.kafka.id
}

output "downstream_topic" {
  description = "Use a separate consumer group for each batch/Redis consumer. Kafka is protected by VPC security groups, not IAM."
  value       = var.kafka_enriched_topic
}

output "downstream_config_parameter_name" {
  description = "SSM SecureString name; grant consumer roles ssm:GetParameter to read with decryption. URLs are not printed in outputs."
  value       = aws_ssm_parameter.downstream.name
}

output "demo_paused" {
  description = "Whether automated traffic is paused, EC2 stopped, and interface endpoints removed."
  value       = var.demo_paused
}
