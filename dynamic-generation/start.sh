#!/usr/bin/env bash
# Turns the generator on: builds the Lambda, starts Kafka and the every-minute schedule.
set -euo pipefail
cd "$(dirname "$0")"

make build
terraform -chdir=terraform init -input=false >/dev/null
terraform -chdir=terraform apply -auto-approve -input=false -var running=true
echo "Generator on. Kafka: $(terraform -chdir=terraform output -raw kafka_brokers)"
