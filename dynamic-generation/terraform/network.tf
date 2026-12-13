resource "aws_vpc" "traffic" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${var.project_name}-vpc" }
}

resource "aws_subnet" "private" {
  for_each                = toset(local.azs)
  vpc_id                  = aws_vpc.traffic.id
  availability_zone       = each.value
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, index(local.azs, each.value))
  map_public_ip_on_launch = false
  tags                    = { Name = "${var.project_name}-private-${each.value}" }
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.traffic.id
  tags   = { Name = "${var.project_name}-private" }
}

resource "aws_route_table_association" "private" {
  for_each       = aws_subnet.private
  subnet_id      = each.value.id
  route_table_id = aws_route_table.private.id
}

resource "aws_security_group" "lambda" {
  name        = "${var.project_name}-lambda"
  description = "Private Lambda clients; no inbound connections"
  vpc_id      = aws_vpc.traffic.id
}

resource "aws_security_group" "kafka" {
  name        = "${var.project_name}-kafka"
  description = "Private single-node Kafka broker and Lambda poller ENIs"
  vpc_id      = aws_vpc.traffic.id
  # Preserve the already-created MSK-era group during this demo migration.
  lifecycle {
    ignore_changes = [description]
  }
}

resource "aws_security_group" "endpoints" {
  name        = "${var.project_name}-endpoints"
  description = "Private AWS API endpoints"
  vpc_id      = aws_vpc.traffic.id
}

resource "aws_vpc_security_group_ingress_rule" "kafka_clients" {
  security_group_id            = aws_security_group.kafka.id
  referenced_security_group_id = aws_security_group.lambda.id
  ip_protocol                  = "tcp"
  from_port                    = 9092
  to_port                      = 9092
}

# The self-managed event-source poller explicitly uses the Kafka security group.
resource "aws_vpc_security_group_ingress_rule" "kafka_self" {
  security_group_id            = aws_security_group.kafka.id
  referenced_security_group_id = aws_security_group.kafka.id
  ip_protocol                  = "tcp"
  from_port                    = 9092
  to_port                      = 9092
}

resource "aws_vpc_security_group_egress_rule" "kafka" {
  for_each                     = { lambda = aws_security_group.lambda.id, poller = aws_security_group.kafka.id }
  security_group_id            = each.value
  referenced_security_group_id = aws_security_group.kafka.id
  ip_protocol                  = "tcp"
  from_port                    = 9092
  to_port                      = 9092
}

resource "aws_vpc_security_group_ingress_rule" "endpoints" {
  for_each                     = { lambda = aws_security_group.lambda.id, poller = aws_security_group.kafka.id }
  security_group_id            = aws_security_group.endpoints.id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_egress_rule" "endpoints" {
  for_each                     = { lambda = aws_security_group.lambda.id, poller = aws_security_group.kafka.id }
  security_group_id            = each.value
  referenced_security_group_id = aws_security_group.endpoints.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

# On-demand Kafka Lambda pollers require private Lambda and STS API connectivity.
resource "aws_vpc_endpoint" "services" {
  for_each            = toset(var.demo_paused ? [] : ["lambda", "sts", "sqs"])
  vpc_id              = aws_vpc.traffic.id
  service_name        = "com.amazonaws.${var.aws_region}.${each.value}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = values(aws_subnet.private)[*].id
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true
  tags                = { Name = "${var.project_name}-${each.value}" }
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.traffic.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.private.id]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = "*"
      Action    = ["s3:GetObject", "s3:PutObject"]
      Resource  = ["${aws_s3_bucket.dataset.arn}/*"]
    }]
  })
}

resource "aws_vpc_security_group_egress_rule" "s3" {
  security_group_id = aws_security_group.lambda.id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_egress_rule" "broker_s3" {
  security_group_id = aws_security_group.kafka.id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}
