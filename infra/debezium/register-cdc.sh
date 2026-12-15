#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="vin-postgres-cdc"

echo "[register-cdc] Waiting for Debezium Connect at ${CONNECT_URL} ..."
for i in $(seq 1 60); do
  if curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

if ! curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
  echo "[register-cdc] ERROR: Debezium Connect did not become ready." >&2
  exit 1
fi

CONFIG_JSON=$(cat <<EOF
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "tasks.max": "1",
  "database.hostname": "postgres",
  "database.port": "5432",
  "database.user": "cdc",
  "database.password": "${CDC_PASSWORD}",
  "database.dbname": "capstone",
  "topic.prefix": "vin",
  "plugin.name": "pgoutput",
  "publication.name": "day28_publication",
  "publication.autocreate.mode": "disabled",
  "slot.name": "vin_day28_slot",
  "table.include.list": "crm.accounts,erp.orders,erp.credit_requests",
  "snapshot.mode": "initial",
  "tombstones.on.delete": "true",
  "decimal.handling.mode": "string",
  "time.precision.mode": "connect",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter",
  "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "value.converter.schemas.enable": "false"
}
EOF
)

echo "[register-cdc] Upserting connector ${CONNECTOR_NAME} ..."
HTTP_CODE=$(curl -sS -o /tmp/cdc_resp.json -w "%{http_code}" \
  -X PUT \
  -H "Content-Type: application/json" \
  -d "${CONFIG_JSON}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config")

if [ "${HTTP_CODE}" != "200" ] && [ "${HTTP_CODE}" != "201" ]; then
  echo "[register-cdc] ERROR HTTP ${HTTP_CODE}: $(cat /tmp/cdc_resp.json)" >&2
  exit 1
fi

echo "[register-cdc] Waiting for connector ${CONNECTOR_NAME} to reach RUNNING state ..."
for i in $(seq 1 30); do
  STATUS=$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)
  if echo "${STATUS}" | grep -q '"state":"RUNNING"' && echo "${STATUS}" | grep -q '"tasks":\[.*"state":"RUNNING"'; then
    echo "[register-cdc] Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "[register-cdc] WARNING: status check did not confirm RUNNING yet: $(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
exit 0
