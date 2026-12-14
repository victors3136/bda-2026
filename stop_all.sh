#!/usr/bin/env bash
# Pauses everything: dashboard, speed layer, batch layer, then the AWS generator + Kafka. All data is kept.
set -euo pipefail
cd "$(dirname "$0")"
export PATH="$PATH:/Applications/Docker.app/Contents/Resources/bin"

pkill -f "streamlit run app.py" || true

(cd speed-layer && docker compose down)
(cd batch-layer && docker compose down)

./dynamic-generation/stop.sh
echo "All stopped."
