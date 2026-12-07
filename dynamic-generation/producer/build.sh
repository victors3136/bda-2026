#!/usr/bin/env bash

set -euo pipefail

MODULE_NAME="cluj-traffic-producer"
BINARY_NAME="bootstrap"
ZIP_PATH="../handlers/producer.zip"

DEPENDENCIES=(
  "github.com/aws/aws-lambda-go/lambda"
  "github.com/segmentio/kafka-go"
)

mkdir -p "$(dirname "${ZIP_PATH}")"

if [ ! -f "go.mod" ]; then
  echo "Initializing go module: ${MODULE_NAME}"
  go mod init "${MODULE_NAME}"
else
  echo "go.mod already exists - skipping init"
fi

echo "Tidying modules..."

if ! go mod tidy; then
  echo "Installing missing dependencies..."
  for dep in "${DEPENDENCIES[@]}"; do
    go get "$dep"
  done
  go mod tidy
fi

export GOOS=linux
export GOARCH=amd64
export CGO_ENABLED=0

echo "Building binary..."
rm -f "${BINARY_NAME}"
go build -tags lambda.norpc -ldflags="-s -w" -o "${BINARY_NAME}" main.go

echo "Creating zip package..."
rm -f "${ZIP_PATH}"
zip -j "${ZIP_PATH}" "${BINARY_NAME}"

echo "Done: ${ZIP_PATH}"