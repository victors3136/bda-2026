# Terraform >= 1.7 supports mocked providers; these tests never contact AWS.
variables {
  demo_paused      = false
  schedule_enabled = true
}

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-central-1a", "eu-central-1b"] }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-12345678901234567" }
  }
  mock_resource "aws_instance" {
    defaults = { private_ip = "10.42.0.45" }
  }
}

run "private_pipeline" {
  command = plan

  assert {
    condition     = length(aws_subnet.private) == 2 && length(aws_vpc_endpoint.services) == 3
    error_message = "The pipeline requires two private subnets and Lambda/STS/SQS endpoints."
  }
  assert {
    condition     = alltrue([for subnet in aws_subnet.private : !subnet.map_public_ip_on_launch])
    error_message = "The pipeline must not assign public IPs."
  }
  assert {
    condition     = length(aws_lambda_function.pipeline) == 3 && length(aws_iam_role.lambda) == 3
    error_message = "Producer, ingestion, and topic administration need separate functions/roles."
  }
  assert {
    condition     = aws_lambda_event_source_mapping.ingestion.topics == toset([var.kafka_raw_topic]) && aws_lambda_event_source_mapping.ingestion.starting_position == "TRIM_HORIZON"
    error_message = "Ingestion must read only raw events, including events preceding poller startup."
  }
  assert {
    condition     = aws_cloudwatch_event_rule.traffic_generator_schedule.state == "ENABLED" && aws_lambda_event_source_mapping.ingestion.batch_size == 100
    error_message = "Default generation and ingestion settings are incorrect."
  }
  assert {
    condition     = aws_lambda_invocation.initialize_topics.lifecycle_scope == "CREATE_ONLY"
    error_message = "Destroy must not invoke the topic administrator."
  }
  assert {
    condition     = aws_instance.kafka.instance_type == "t3.small" && !aws_instance.kafka.associate_public_ip_address && aws_instance.kafka.metadata_options[0].http_tokens == "required"
    error_message = "Use the small private broker with IMDSv2, never a public Kafka instance."
  }
  assert {
    condition     = aws_vpc_security_group_ingress_rule.kafka_clients.from_port == 9092 && jsondecode(aws_lambda_invocation.initialize_topics.input).replication_factor == 1
    error_message = "Single-node private Kafka requires port 9092 and replication factor one."
  }
}

run "disabled_generator" {
  command = plan
  variables {
    schedule_enabled = false
  }
  assert {
    condition     = aws_cloudwatch_event_rule.traffic_generator_schedule.state == "DISABLED"
    error_message = "It must be possible to pause generation without destroying Kafka."
  }
}

run "reject_topic_loop" {
  command = plan
  variables {
    kafka_enriched_topic = "cluj-traffic-raw"
  }
  expect_failures = [aws_lambda_invocation.initialize_topics]
}

run "reject_invalid_batch_size" {
  command = plan
  variables {
    events_per_invocation = 0
  }
  expect_failures = [var.events_per_invocation]
}

run "downstream_contract" {
  command = plan
  assert {
    condition     = var.kafka_raw_topic == "cluj-traffic-raw" && var.kafka_enriched_topic == "cluj-traffic-events"
    error_message = "Preserve the Redis consumer's topic without creating an ingestion loop."
  }
  assert {
    condition     = aws_ssm_parameter.downstream.type == "SecureString" && aws_ssm_parameter.downstream.name == "/cluj-traffic/downstream/config"
    error_message = "Destination configuration must be stored as an SSM SecureString."
  }
}

run "reject_invalid_redis_uri" {
  command = plan
  variables {
    redis_url = "https://example.invalid"
  }
  expect_failures = [var.redis_url]
}

run "configurable_destinations" {
  command = plan
  override_resource {
    target          = aws_instance.kafka
    override_during = plan
    values = {
      private_ip = "10.42.0.45"
    }
  }
  variables {
    redis_url      = "rediss://redis.example.invalid:6379/0"
    delta_lake_url = "s3://example-delta-bucket/traffic"
  }
  assert {
    condition     = jsondecode(aws_ssm_parameter.downstream.value).redis_url == var.redis_url && jsondecode(aws_ssm_parameter.downstream.value).delta_lake_url == var.delta_lake_url
    error_message = "Destination URIs must be configurable without code changes."
  }
}

run "paused_demo" {
  command = plan
  variables {
    demo_paused = true
  }
  assert {
    condition     = !aws_lambda_event_source_mapping.ingestion.enabled && aws_cloudwatch_event_rule.traffic_generator_schedule.state == "DISABLED"
    error_message = "Pausing must disable both traffic generation and ingestion."
  }
  assert {
    condition     = aws_ec2_instance_state.kafka.state == "stopped" && !aws_ec2_instance_state.kafka.force
    error_message = "Pausing must gracefully stop EC2 without terminating its disk."
  }
  assert {
    condition     = length(aws_vpc_endpoint.services) == 0 && !aws_cloudwatch_metric_alarm.ingestion_silent.actions_enabled
    error_message = "Paused demos must not keep billable interface endpoints or silent-ingestion notifications active."
  }
}
