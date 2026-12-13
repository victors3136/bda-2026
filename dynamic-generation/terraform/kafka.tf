data "aws_ssm_parameter" "amazon_linux" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

locals {
  broker_artifacts = {
    kafka = abspath("${path.module}/${var.kafka_archive_path}")
    java  = abspath("${path.module}/${var.java_archive_path}")
  }
}

resource "aws_s3_object" "broker_artifact" {
  for_each     = local.broker_artifacts
  bucket       = aws_s3_bucket.dataset.id
  key          = "broker-artifacts/${each.key}-${filesha256(each.value)}.tar.gz"
  source       = each.value
  source_hash  = filesha256(each.value)
  content_type = "application/gzip"
  depends_on   = [aws_s3_bucket_versioning.dataset, aws_s3_bucket_server_side_encryption_configuration.dataset]
}

resource "aws_iam_role" "broker" {
  name = "${var.project_name}-broker-role"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy" "broker_artifacts" {
  name = "read-bootstrap-artifacts"
  role = aws_iam_role.broker.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["s3:GetObject"], Resource = [for object in aws_s3_object.broker_artifact : object.arn] }]
  })
}

resource "aws_iam_instance_profile" "broker" {
  name = "${var.project_name}-broker"
  role = aws_iam_role.broker.name
}

resource "aws_instance" "kafka" {
  ami                         = nonsensitive(data.aws_ssm_parameter.amazon_linux.value)
  instance_type               = var.kafka_instance_type
  subnet_id                   = aws_subnet.private[local.azs[0]].id
  private_ip                  = local.kafka_private_ip
  vpc_security_group_ids      = [aws_security_group.kafka.id]
  associate_public_ip_address = false
  iam_instance_profile        = aws_iam_instance_profile.broker.name
  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/templates/kafka-user-data.sh.tftpl", {
    region       = var.aws_region
    bucket       = aws_s3_bucket.dataset.id
    kafka_key    = aws_s3_object.broker_artifact["kafka"].key
    java_key     = aws_s3_object.broker_artifact["java"].key
    kafka_sha256 = filesha256(local.broker_artifacts.kafka)
    java_sha256  = filesha256(local.broker_artifacts.java)
  })
  root_block_device {
    volume_size           = 12
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
  }
  metadata_options {
    http_tokens = "required"
  }
  credit_specification {
    cpu_credits = "standard"
  }
  tags = { Name = "${var.project_name}-kafka-demo" }
  depends_on = [
    aws_iam_role_policy.broker_artifacts,
    aws_vpc_endpoint.s3,
    aws_route_table_association.private,
    aws_vpc_security_group_egress_rule.broker_s3,
  ]
}

# Manage power without terminating the broker or deleting its Kafka/EBS data.
resource "aws_ec2_instance_state" "kafka" {
  instance_id = aws_instance.kafka.id
  state       = var.demo_paused ? "stopped" : "running"
  force       = false
  depends_on  = [aws_cloudwatch_event_rule.traffic_generator_schedule]
}
