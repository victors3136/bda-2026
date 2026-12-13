#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
mkdir -p ../handlers .build
go mod download
go test ./...

export GOOS=linux GOARCH=amd64 CGO_ENABLED=0
for name in producer ingestion topics; do
  source_dir="./cmd/${name}"
  if [[ "${name}" == producer ]]; then source_dir="."; fi
  mkdir -p ".build/${name}"
  go build -buildvcs=false -trimpath -tags lambda.norpc -ldflags="-s -w" -o ".build/${name}/bootstrap" "${source_dir}"
  chmod +x ".build/${name}/bootstrap"
  rm -f "../handlers/${name}.zip"
  zip -j "../handlers/${name}.zip" ".build/${name}/bootstrap"
done
echo "Built producer, ingestion, and topic initializer Lambda packages."