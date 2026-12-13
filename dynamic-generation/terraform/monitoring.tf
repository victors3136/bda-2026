resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  for_each            = local.functions
  alarm_name          = "${var.project_name}-${each.key}-errors"
  alarm_description   = "Lambda errors; inspect the function logs and failure queues"
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  dimensions          = { FunctionName = aws_lambda_function.pipeline[each.key].function_name }
  alarm_actions       = var.alarm_action_arns
}

resource "aws_cloudwatch_metric_alarm" "failure_queues" {
  for_each            = aws_sqs_queue.failures
  alarm_name          = "${var.project_name}-${each.key}-queue-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  dimensions          = { QueueName = each.value.name }
  alarm_actions       = var.alarm_action_arns
}

resource "aws_cloudwatch_metric_alarm" "ingestion_lag" {
  alarm_name          = "${var.project_name}-ingestion-offset-lag"
  alarm_description   = "Kafka ingestion is falling behind; check retries, IAM, and networking"
  namespace           = "AWS/Lambda"
  metric_name         = "OffsetLag"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 1000
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  dimensions          = { FunctionName = aws_lambda_function.pipeline["ingestion"].function_name }
  alarm_actions       = var.alarm_action_arns
}

resource "aws_cloudwatch_metric_alarm" "ingestion_silent" {
  alarm_name          = "${var.project_name}-ingestion-silent"
  alarm_description   = "No ingestion invocations despite an enabled producer; inspect the Kafka event-source mapping"
  namespace           = "AWS/Lambda"
  metric_name         = "Invocations"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = var.schedule_enabled && !var.demo_paused ? "breaching" : "notBreaching"
  dimensions          = { FunctionName = aws_lambda_function.pipeline["ingestion"].function_name }
  actions_enabled     = var.schedule_enabled && !var.demo_paused
  alarm_actions       = var.alarm_action_arns
}