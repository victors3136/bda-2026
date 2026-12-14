#!/usr/bin/env bash
# Starts everything: AWS generator + Kafka, speed layer, batch layer and the dashboard.
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"

docker info >/dev/null 2>&1 || { echo "Docker is not running. Start Docker Desktop first."; exit 1; }

./dynamic-generation/start.sh

brokers=$(terraform -chdir=dynamic-generation/terraform output -raw kafka_brokers)
for dir in speed-layer batch-layer; do
  [ -f "$dir/.env" ] || printf 'KAFKA_BROKERS=%s\nKAFKA_TOPIC=cluj-traffic-events\n' "$brokers" > "$dir/.env"
done

(cd speed-layer && docker compose up -d)
(cd batch-layer && docker compose up -d --build)

cd frontend
[ -d .venv ] || { python3 -m venv .venv && .venv/bin/pip install -r requirements.txt; }
BATCH_API_URL=http://localhost:8000/api/traffic/aggregates \
  nohup .venv/bin/streamlit run app.py --server.headless true > /tmp/cluj-dashboard.log 2>&1 &
echo "All started. Dashboard: http://localhost:8501 (log: /tmp/cluj-dashboard.log)"
