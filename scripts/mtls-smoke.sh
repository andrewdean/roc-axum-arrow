#!/usr/bin/env bash
# End-to-end mutual TLS (mTLS) verification between data-explorer and flight-server.
# Generates an ephemeral CA + server + client certificate chain via openssl,
# proves unauthenticated clients are rejected, and verifies /readyz + SQL over mTLS Flight.
set -euo pipefail

FLIGHT_PORT="${MTLS_FLIGHT_PORT:-48817}"
HTTP_PORT="${MTLS_HTTP_PORT:-4157}"
FLIGHT_BIN="${FLIGHT_BIN:-./target/release/flight-server}"
HOST_BIN="${HOST_BIN:-./data-explorer}"

TMP_DIR="$(mktemp -d)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

echo "[mtls] generating ephemeral CA, server (SAN=localhost,127.0.0.1), and client certs..."
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$TMP_DIR/ca.key" -out "$TMP_DIR/ca.crt" \
  -days 1 -subj "/CN=roc-arrow-test-ca" >/dev/null 2>&1

cat >"$TMP_DIR/server.ext" <<'EXT'
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1
EXT

openssl req -newkey rsa:2048 -nodes \
  -keyout "$TMP_DIR/server.key" -out "$TMP_DIR/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1
openssl x509 -req -in "$TMP_DIR/server.csr" -CA "$TMP_DIR/ca.crt" -CAkey "$TMP_DIR/ca.key" \
  -CAcreateserial -out "$TMP_DIR/server.crt" -days 1 -extfile "$TMP_DIR/server.ext" >/dev/null 2>&1

cat >"$TMP_DIR/client.ext" <<'EXT'
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EXT

openssl req -newkey rsa:2048 -nodes \
  -keyout "$TMP_DIR/client.key" -out "$TMP_DIR/client.csr" \
  -subj "/CN=roc-axum-host-client" >/dev/null 2>&1
openssl x509 -req -in "$TMP_DIR/client.csr" -CA "$TMP_DIR/ca.crt" -CAkey "$TMP_DIR/ca.key" \
  -CAcreateserial -out "$TMP_DIR/client.crt" -days 1 -extfile "$TMP_DIR/client.ext" >/dev/null 2>&1

mkdir -p "$TMP_DIR/flight_data" "$TMP_DIR/host_data"
cp equity-000.csv account-000.csv venues-000.csv "$TMP_DIR/flight_data/"
cp equity-000.csv account-000.csv venues-000.csv "$TMP_DIR/host_data/"

echo "[mtls] starting flight-server with strict mTLS on 127.0.0.1:${FLIGHT_PORT} (isolated DATA_DIR)..."
FLIGHT_BIND_ADDR="127.0.0.1:${FLIGHT_PORT}" \
DATA_DIR="$TMP_DIR/flight_data" \
FLIGHT_TLS_CERT="$TMP_DIR/server.crt" \
FLIGHT_TLS_KEY="$TMP_DIR/server.key" \
FLIGHT_TLS_CLIENT_CA="$TMP_DIR/ca.crt" \
  "$FLIGHT_BIN" >"$TMP_DIR/flight.log" 2>&1 &
PIDS+=($!)

sleep 1

echo "[mtls] verifying plaintext / unauthenticated Flight probe is rejected..."
if "$FLIGHT_BIN" --health-check "http://127.0.0.1:${FLIGHT_PORT}" >/dev/null 2>&1; then
  echo "[mtls] ERROR: plaintext probe unexpectedly succeeded against mTLS flight-server!" >&2
  exit 1
fi

echo "[mtls] starting data-explorer with client cert + CA against https://127.0.0.1:${FLIGHT_PORT}..."
BIND_ADDR="127.0.0.1:${HTTP_PORT}" \
DATA_DIR="$TMP_DIR/host_data" \
FLIGHT_ADDR="https://127.0.0.1:${FLIGHT_PORT}" \
FLIGHT_TLS_CA_CERT="$TMP_DIR/ca.crt" \
FLIGHT_TLS_CLIENT_CERT="$TMP_DIR/client.crt" \
FLIGHT_TLS_CLIENT_KEY="$TMP_DIR/client.key" \
FLIGHT_TLS_DOMAIN="localhost" \
  "$HOST_BIN" >"$TMP_DIR/host.log" 2>&1 &
PIDS+=($!)

READY_OK=0
for _ in $(seq 1 40); do
  if BODY="$(curl -fsS "http://127.0.0.1:${HTTP_PORT}/readyz" 2>/dev/null)" && [[ "$BODY" == *'"flight":"connected"'* ]]; then
    echo "[mtls] /readyz OK: $BODY"
    READY_OK=1
    break
  fi
  sleep 0.25
done
if [ "$READY_OK" -ne 1 ]; then
  echo "[mtls] ERROR: /readyz did not become ready over mTLS" >&2
  cat "$TMP_DIR/flight.log" "$TMP_DIR/host.log" >&2 || true
  exit 1
fi

echo "[mtls] verifying SQL query execution over mutual-TLS Arrow Flight gRPC..."
SQL_BODY="$(curl -fsS -X POST "http://127.0.0.1:${HTTP_PORT}/api/query?format=json&role=admin" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT venue, venue_name FROM venues ORDER BY venue"}')"
if [[ "$SQL_BODY" != *"Cboe BZX Equities"* ]]; then
  echo "[mtls] ERROR: unexpected SQL response over mTLS: $SQL_BODY" >&2
  exit 1
fi

echo "[mtls] verifying Admin dataset upload replicates over mTLS Arrow Flight DoAction into isolated flight-server DATA_DIR..."
UP_BODY="$(curl -fsS -X POST "http://127.0.0.1:${HTTP_PORT}/api/datasets/upload?name=mtls_orders.csv&role=admin" \
  -H "Origin: http://127.0.0.1:${HTTP_PORT}" \
  -H "Content-Type: text/csv" \
  --data-binary $'order_id,desk,notional\n1,EMEA,42000\n2,US,58000\n')"
if [[ "$UP_BODY" != *'"flight_synced":true'* ]] || [ ! -f "$TMP_DIR/flight_data/mtls_orders.csv" ]; then
  echo "[mtls] ERROR: distributed Flight upload replication failed: $UP_BODY" >&2
  exit 1
fi
UP_SQL="$(curl -fsS -X POST "http://127.0.0.1:${HTTP_PORT}/api/query?format=json&role=admin" \
  -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT COUNT(*) AS cnt, SUM(notional) AS total_notional FROM mtls_orders"}')"
if [[ "$UP_SQL" != *'100000'* ]]; then
  echo "[mtls] ERROR: failed to query remotely replicated dataset over mTLS: $UP_SQL" >&2
  exit 1
fi

echo "[mtls] Arrow Flight mutual TLS smoke test PASSED (plaintext rejected, /readyz connected, SQL + DoAction upload over mTLS OK)."
