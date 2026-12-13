data "archive_file" "generator" {
  type        = "zip"
  source_file = "${path.module}/../producer/build/bootstrap"
  output_path = "${path.module}/../producer/build/generator.zip"
}

resource "aws_iam_role" "generator" {
  name = "cluj-traffic-generator"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "lambda.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "generator_logs" {
  role       = aws_iam_role.generator.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_lambda_function" "generator" {
  function_name    = "cluj-traffic-generator"
  role             = aws_iam_role.generator.arn
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  filename         = data.archive_file.generator.output_path
  source_code_hash = data.archive_file.generator.output_base64sha256
  memory_size      = 256
  timeout          = 60
  environment {
    variables = {
      KAFKA_BROKERS = local.brokers
      KAFKA_TOPIC   = local.topic
      FLEET_SIZE    = var.fleet_size
    }
  }
}

resource "aws_cloudwatch_event_rule" "every_minute" {
  name                = "cluj-traffic-every-minute"
  schedule_expression = "rate(1 minute)"
  state               = var.running ? "ENABLED" : "DISABLED"
  depends_on          = [aws_ec2_instance_state.kafka]
}

resource "aws_cloudwatch_event_target" "generator" {
  rule = aws_cloudwatch_event_rule.every_minute.name
  arn  = aws_lambda_function.generator.arn
}

resource "aws_lambda_permission" "eventbridge" {
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.generator.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.every_minute.arn
}
