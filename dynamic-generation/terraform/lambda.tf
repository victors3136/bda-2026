resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = local.functions
  name              = "/aws/lambda/${var.project_name}-${each.value.suffix}"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "pipeline" {
  for_each         = local.functions
  function_name    = "${var.project_name}-${each.value.suffix}"
  role             = aws_iam_role.lambda[each.key].arn
  handler          = "bootstrap"
  runtime          = "provided.al2023"
  architectures    = ["x86_64"]
  filename         = "${local.package_dir}/${each.key}.zip"
  source_code_hash = filebase64sha256("${local.package_dir}/${each.key}.zip")
  memory_size      = each.value.memory
  timeout          = each.value.timeout

  vpc_config {
    subnet_ids         = values(aws_subnet.private)[*].id
    security_group_ids = [aws_security_group.lambda.id]
  }

  environment {
    variables = merge({
      KAFKA_BROKERS           = local.kafka_brokers
      KAFKA_SECURITY_PROTOCOL = "PLAINTEXT"
      }, each.key == "topics" ? {} : {
      DATASET_BUCKET = aws_s3_bucket.dataset.id
      DATASET_KEY    = aws_s3_object.roads.key
      }, each.key == "producer" ? {
      KAFKA_RAW_TOPIC       = var.kafka_raw_topic
      EVENTS_PER_INVOCATION = tostring(var.events_per_invocation)
      } : {}, each.key == "ingestion" ? {
      KAFKA_ENRICHED_TOPIC     = var.kafka_enriched_topic
      INVALID_EVENTS_QUEUE_URL = aws_sqs_queue.failures["invalid-events"].url
    } : {})
  }

  depends_on = [
    aws_iam_role_policy.runtime,
    aws_vpc_endpoint.services,
    aws_vpc_endpoint.s3,
    aws_route_table_association.private,
    aws_vpc_security_group_ingress_rule.kafka_clients,
    aws_vpc_security_group_ingress_rule.kafka_self,
    aws_vpc_security_group_ingress_rule.endpoints,
    aws_vpc_security_group_egress_rule.kafka,
    aws_vpc_security_group_egress_rule.endpoints,
    aws_vpc_security_group_egress_rule.s3,
  ]
}

# Runs inside the VPC on apply. Terraform's AWS credentials need lambda:InvokeFunction.
resource "aws_lambda_invocation" "initialize_topics" {
  function_name   = aws_lambda_function.pipeline["topics"].function_name
  lifecycle_scope = "CREATE_ONLY"
  input = jsonencode({
    topics             = [var.kafka_raw_topic, var.kafka_enriched_topic]
    partitions         = var.kafka_partitions
    retention_ms       = tostring(var.kafka_retention_hours * 3600000)
    replication_factor = 1
  })
  triggers = {
    instance = aws_instance.kafka.id
    code     = aws_lambda_function.pipeline["topics"].source_code_hash
    brokers  = local.kafka_brokers
  }
  lifecycle {
    precondition {
      condition     = var.kafka_raw_topic != var.kafka_enriched_topic
      error_message = "Raw and enriched topics must differ to avoid an ingestion feedback loop."
    }
  }
}

resource "aws_lambda_event_source_mapping" "ingestion" {
  function_name                      = aws_lambda_function.pipeline["ingestion"].arn
  topics                             = [var.kafka_raw_topic]
  starting_position                  = "TRIM_HORIZON"
  batch_size                         = 100
  maximum_batching_window_in_seconds = 1
  enabled                            = !var.demo_paused
  self_managed_event_source {
    endpoints = { KAFKA_BOOTSTRAP_SERVERS = local.kafka_brokers }
  }
  self_managed_kafka_event_source_config {
    consumer_group_id = "${var.project_name}-ingestion"
  }
  dynamic "source_access_configuration" {
    for_each = aws_subnet.private
    content {
      type = "VPC_SUBNET"
      uri  = "subnet:${source_access_configuration.value.id}"
    }
  }
  source_access_configuration {
    type = "VPC_SECURITY_GROUP"
    uri  = "security_group:${aws_security_group.kafka.id}"
  }
  depends_on = [aws_lambda_invocation.initialize_topics]
}

resource "aws_lambda_function_event_invoke_config" "producer" {
  function_name                = aws_lambda_function.pipeline["producer"].function_name
  maximum_event_age_in_seconds = 120
  maximum_retry_attempts       = 2
  destination_config {
    on_failure {
      destination = aws_sqs_queue.failures["generator"].arn
    }
  }
}

resource "aws_cloudwatch_event_rule" "traffic_generator_schedule" {
  name                = "${var.project_name}-generator-schedule"
  description         = "Generate dataset-backed Cluj-Napoca traffic observations"
  schedule_expression = var.schedule_expression
  state               = var.schedule_enabled && !var.demo_paused ? "ENABLED" : "DISABLED"
  depends_on          = [aws_lambda_invocation.initialize_topics, aws_lambda_event_source_mapping.ingestion]
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.pipeline["producer"].function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.traffic_generator_schedule.arn
}

resource "aws_cloudwatch_event_target" "invoke_generator_lambda" {
  rule      = aws_cloudwatch_event_rule.traffic_generator_schedule.name
  target_id = "TrafficEventGeneratorLambda"
  arn       = aws_lambda_function.pipeline["producer"].arn
  retry_policy {
    maximum_event_age_in_seconds = 120
    maximum_retry_attempts       = 2
  }
  dead_letter_config {
    arn = aws_sqs_queue.failures["delivery"].arn
  }
  depends_on = [
    aws_lambda_permission.allow_eventbridge,
    aws_sqs_queue_policy.delivery,
    aws_lambda_function_event_invoke_config.producer,
  ]
}