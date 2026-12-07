terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# 1. IAM Role for Lambda Execution
resource "aws_iam_role" "producer_lambda_role" {
  name = "${var.project_name}-producer-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_basic_logs" {
  role       = aws_iam_role.producer_lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Optional: Attach VPC execution policy if your Kafka cluster is inside a private VPC (e.g., AWS MSK)
# resource "aws_iam_role_policy_attachment" "lambda_vpc_access" {
#   role       = aws_iam_role.producer_lambda_role.name
#   policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
# }

# 2. CloudWatch Log Group (with 7-day retention to keep costs near zero)
resource "aws_cloudwatch_log_group" "producer_logs" {
  name              = "/aws/lambda/${var.project_name}-event-generator"
  retention_in_days = 7
}

# 3. Go Lambda Function (Traffic Event Generator)
resource "aws_lambda_function" "traffic_event_generator" {
  function_name    = "${var.project_name}-event-generator"
  role             = aws_iam_role.producer_lambda_role.arn
  handler          = "bootstrap"
  runtime          = "provided.al2023"
  architectures    = ["x86_64"]
  filename         = var.producer_zip_path
  source_code_hash = filebase64sha256(var.producer_zip_path)
  memory_size      = 128
  timeout          = 10

  environment {
    variables = {
      KAFKA_BROKERS  = var.kafka_brokers
      KAFKA_TOPIC    = var.kafka_topic
      KAFKA_USE_TLS  = var.kafka_use_tls
      KAFKA_USERNAME = var.kafka_username
      KAFKA_PASSWORD = var.kafka_password
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.producer_logs,
    aws_iam_role_policy_attachment.lambda_basic_logs
  ]
}

# 4. EventBridge Rule (Cron/Rate Scheduler)
resource "aws_cloudwatch_event_rule" "traffic_generator_schedule" {
  name                = "${var.project_name}-generator-schedule"
  description         = "Triggers the Go Traffic Event Generator Lambda periodically"
  schedule_expression = var.schedule_expression
}

resource "aws_cloudwatch_event_target" "invoke_generator_lambda" {
  rule      = aws_cloudwatch_event_rule.traffic_generator_schedule.name
  target_id = "TrafficEventGeneratorLambda"
  arn       = aws_lambda_function.traffic_event_generator.arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.traffic_event_generator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.traffic_generator_schedule.arn
}

output "lambda_function_name" {
  value = aws_lambda_function.traffic_event_generator.function_name
}

output "eventbridge_rule_arn" {
  value = aws_cloudwatch_event_rule.traffic_generator_schedule.arn
}