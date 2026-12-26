#!/usr/bin/env bash
# Wait until every anydbd node answers /livez and /healthz with HTTP 200 ("ok").
# Nodes use host networking, so the admin loopback ports in docker/.env are
# directly reachable from this host process.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker-compose.yml}
ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck source=docker/.env
  . "$ENV_FILE"
  set +a
fi

for var in ANYDB1_ADMIN_PORT ANYDB2_ADMIN_PORT ANYDB3_ADMIN_PORT; do
  if [ -z "${!var:-}" ]; then
    echo "wait_ready: $var is not set; define it in $ENV_FILE" >&2
    exit 1
  fi
done

ADMIN_PORT_LI=(
  "$ANYDB1_ADMIN_PORT"
  "$ANYDB2_ADMIN_PORT"
  "$ANYDB3_ADMIN_PORT"
)

if ! command -v curl >/dev/null 2>&1; then
  echo 'wait_ready: curl is required' >&2
  exit 1
fi

probe_ok() {
  local port=$1
  local path=$2
  local body
  body=$(curl -fsS --max-time 2 "http://127.0.0.1:${port}${path}" 2>/dev/null) || return 1
  [[ ${body//$'\n'/} == ok ]]
}

ready() {
  for port in "${ADMIN_PORT_LI[@]}"; do
    probe_ok "$port" /livez || return 1
    probe_ok "$port" /healthz || return 1
  done
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_ready: anydbd cluster not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps >&2 || true
    echo "wait_ready: inspect node logs with: docker compose --env-file $ENV_FILE -f $COMPOSE_FILE logs --tail=50" >&2
    exit 1
  fi
  sleep 1
done

echo 'wait_ready: all anydbd symmetric nodes are ready (/healthz ok)'
