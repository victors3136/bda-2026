#!/usr/bin/env bash
# Turns the generator off: stops Kafka and disables the schedule. Data and the Kafka address are kept.
set -euo pipefail
cd "$(dirname "$0")"

[ -f producer/build/bootstrap ] || make build
terraform -chdir=terraform init -input=false >/dev/null
terraform -chdir=terraform apply -auto-approve -input=false -var running=false
echo "Generator off."
