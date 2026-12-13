# Preserve the original producer's resource identities if this starter was already applied.
moved {
  from = aws_iam_role.producer_lambda_role
  to   = aws_iam_role.lambda["producer"]
}

moved {
  from = aws_cloudwatch_log_group.producer_logs
  to   = aws_cloudwatch_log_group.lambda["producer"]
}

moved {
  from = aws_lambda_function.traffic_event_generator
  to   = aws_lambda_function.pipeline["producer"]
}