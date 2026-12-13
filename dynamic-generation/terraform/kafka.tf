data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

# Demo only: plain Kafka open to the internet so laptops and the Lambda can reach it.
resource "aws_security_group" "kafka" {
  name = "cluj-traffic-kafka"
  ingress {
    from_port   = 9092
    to_port     = 9092
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# A fixed public IP survives stop/start, so the advertised Kafka address never changes.
resource "aws_eip" "kafka" {
  domain = "vpc"
}

resource "aws_instance" "kafka" {
  ami                         = nonsensitive(data.aws_ssm_parameter.al2023.value)
  instance_type               = "t3.small"
  vpc_security_group_ids      = [aws_security_group.kafka.id]
  user_data_replace_on_change = true
  tags                        = { Name = "cluj-traffic-kafka" }
  user_data                   = <<-EOF
    #!/bin/bash
    set -eux
    dnf install -y java-17-amazon-corretto-headless
    mkdir -p /opt/kafka /var/lib/kafka
    curl -fsSL https://archive.apache.org/dist/kafka/3.9.1/kafka_2.13-3.9.1.tgz | tar -xz --strip-components=1 -C /opt/kafka
    cat > /opt/kafka/config/demo.properties <<CONF
    process.roles=broker,controller
    node.id=1
    controller.quorum.voters=1@127.0.0.1:9093
    listeners=PLAINTEXT://:9092,CONTROLLER://127.0.0.1:9093
    advertised.listeners=PLAINTEXT://${aws_eip.kafka.public_ip}:9092
    controller.listener.names=CONTROLLER
    listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
    log.dirs=/var/lib/kafka
    num.partitions=3
    offsets.topic.replication.factor=1
    transaction.state.log.replication.factor=1
    transaction.state.log.min.isr=1
    log.retention.hours=24
    CONF
    /opt/kafka/bin/kafka-storage.sh format -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c /opt/kafka/config/demo.properties
    cat > /etc/systemd/system/kafka.service <<UNIT
    [Unit]
    After=network-online.target
    [Service]
    Environment="KAFKA_HEAP_OPTS=-Xms256m -Xmx512m"
    ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/demo.properties
    Restart=on-failure
    [Install]
    WantedBy=multi-user.target
    UNIT
    systemctl enable --now kafka
  EOF
}

resource "aws_eip_association" "kafka" {
  instance_id   = aws_instance.kafka.id
  allocation_id = aws_eip.kafka.id
}

resource "aws_ec2_instance_state" "kafka" {
  instance_id = aws_instance.kafka.id
  state       = var.running ? "running" : "stopped"
}
