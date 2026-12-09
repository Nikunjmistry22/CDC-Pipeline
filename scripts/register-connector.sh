#!/usr/bin/env bash
# Create or update a connector from connectors/<name>.json, then show its status.
# Usage: bash scripts/register-connector.sh postgres-source
#        bash scripts/register-connector.sh snowflake-sink
set -euo pipefail

name="${1:?usage: $0 <connector-name>  (a file in connectors/)}"
file="connectors/${name}.json"
connect="http://localhost:8083"

[ -f "$file" ] || { echo "No such file: $file" >&2; exit 1; }

echo "Waiting for Kafka Connect at $connect ..."
until curl -sf "$connect/connectors" > /dev/null; do sleep 3; done

# PUT .../config creates the connector, or updates it if it already exists.
curl -sf -X PUT -H "Content-Type: application/json" \
     --data @"$file" "$connect/connectors/${name}/config" > /dev/null
echo "Submitted $name. Status in 5 seconds:"
sleep 5
curl -s "$connect/connectors/${name}/status" | jq .
