#!/usr/bin/env bash
# Registers the Debezium connector with Kafka Connect.
# Reads the real credentials from .env and fills them into debezium/connector.json.
set -euo pipefail

cd "$(dirname "$0")/.."

# Load POSTGRES_USER and POSTGRES_PASSWORD from .env into this shell.
set -a
. ./.env
set +a

# Replace the placeholders, then send the result to Connect's REST API on port 8083.
PAYLOAD=$(sed \
  -e "s|__POSTGRES_USER__|${POSTGRES_USER}|" \
  -e "s|__POSTGRES_PASSWORD__|${POSTGRES_PASSWORD}|" \
  debezium/connector.json)

curl -sS -X POST \
  -H "Content-Type: application/json" \
  --data "$PAYLOAD" \
  localhost:8083/connectors
echo
