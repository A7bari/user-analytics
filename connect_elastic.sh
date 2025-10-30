#!/usr/bin/env bash
set -euo pipefail

# Optional debug (DEBUG=1 ./connect_elastic.sh -u ...)
[[ "${DEBUG:-}" == "1" ]] && set -x

# Defaults
CONNECT_URL=""
CONNECTOR_NAME="elasticsearch-sink-connector"
TOPICS="raw-events,session-events"
ES_URL="http://elasticsearch:9200"
AUTH=""        # format: user:pass (optional)
CURL_EXTRA=""  # e.g., "-k" for insecure TLS

usage() {
  cat <<EOF
Usage:
  $(basename "$0") -u CONNECT_URL [-n CONNECTOR_NAME] [-t TOPICS] [-e ES_URL] [-a USER:PASS] [-- -k]

Required:
  -u  Kafka Connect REST base URL (e.g., http://localhost:8083)

Optional:
  -n  Connector name (default: ${CONNECTOR_NAME})
  -t  Topic(s), comma-separated (default: ${TOPICS})
  -e  Elasticsearch URL (default: ${ES_URL})
  -a  Basic auth for Connect REST API (format: user:pass)
  --  Pass anything after this to curl (e.g., -k)

Examples:
  $(basename "$0") -u http://localhost:8083
  $(basename "$0") -u http://localhost:8083 -t logs,metrics -e http://elasticsearch:9200
  $(basename "$0") -u https://connect.mycorp:8443 -a connectuser:secret -- -k
EOF
}

# Parse args
while [[ $# -gt 0 ]]; do
  case "$1" in
    -u) CONNECT_URL="$2"; shift 2;;
    -n) CONNECTOR_NAME="$2"; shift 2;;
    -t) TOPICS="$2"; shift 2;;
    -e) ES_URL="$2"; shift 2;;
    -a) AUTH="$2"; shift 2;;
    --) shift; CURL_EXTRA="$*"; break;;
    -h|--help) usage; exit 0;;
    *) echo "Unknown argument: $1" >&2; usage; exit 1;;
  esac
done

if [[ -z "${CONNECT_URL}" ]]; then
  echo "ERROR: -u CONNECT_URL is required." >&2
  usage
  exit 1
fi

# Build curl auth flag (if provided) — nounset-safe for macOS bash
declare -a AUTH_FLAG=()
if [[ -n "${AUTH:-}" ]]; then
  AUTH_FLAG=(-u "${AUTH}")
fi

# Connector config JSON (expand variables)
CONFIG_JSON=$(cat <<JSON
{
  "name": "${CONNECTOR_NAME}",
  "config": {
    "connector.class": "io.confluent.connect.elasticsearch.ElasticsearchSinkConnector",
    "topics": "${TOPICS}",
    "connection.url": "${ES_URL}",
    "type.name": "_doc",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
    "schema.ignore": "true",
    "key.ignore": "true"
  }
}
JSON
)

# Function to check if connector exists
connector_exists() {
  local http_code
  http_code=$(curl -s ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
    -o /dev/null -w "%{http_code}" \
    "${CONNECT_URL}/connectors/${CONNECTOR_NAME}")
  [[ "$http_code" == "200" ]]
}

# Create connector (POST /connectors)
create_connector() {
  echo "Creating connector '${CONNECTOR_NAME}' at ${CONNECT_URL}..."
  curl -sS ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
    -H "Content-Type: application/json" \
    -X POST "${CONNECT_URL}/connectors" \
    -d "${CONFIG_JSON}"
  echo
}

# Update connector (PUT /connectors/{name}/config) — idempotent
update_connector() {
  echo "Updating connector '${CONNECTOR_NAME}' at ${CONNECT_URL}..."
  curl -sS ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
    -H "Content-Type: application/json" \
    -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
    -d "$(echo "${CONFIG_JSON}" | jq -c '.config')"
  echo
}

# Ensure jq exists if we need to PUT only config subobject
if ! command -v jq >/dev/null 2>&1; then
  echo "NOTICE: 'jq' not found. Falling back to recreate (POST) behavior."
  if connector_exists; then
    echo "Connector exists; deleting then recreating to apply config..."
    curl -sS ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
      -X DELETE "${CONNECT_URL}/connectors/${CONNECTOR_NAME}" >/dev/null || true
  fi
  create_connector
  echo "Done. Status:"
  curl -sS ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
    "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true
  exit 0
fi

# Main flow: create or update
if connector_exists; then
  update_connector
else
  create_connector
fi

echo "Done. Status:"
curl -sS ${CURL_EXTRA} ${AUTH_FLAG[@]+"${AUTH_FLAG[@]}"} \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" | jq .
