#!/usr/bin/env bash
# Wait until every PD node reports healthy and every TiKV node answers its
# status endpoint. PD and TiKV use host networking, so the loopback ports in
# docker/.env are reachable from this process exactly as the nodes advertise
# them.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker-compose.yml}
ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

# Published ports live in docker/.env, next to the compose file.
if [ -f "$ENV_FILE" ]; then
  set -a
  # shellcheck source=docker/.env
  . "$ENV_FILE"
  set +a
fi

for var in PD1_PORT PD2_PORT PD3_PORT \
  TIKV1_STATUS_PORT TIKV2_STATUS_PORT TIKV3_STATUS_PORT; do
  if [ -z "${!var:-}" ]; then
    echo "wait_ready: $var is not set; define it in $ENV_FILE" >&2
    exit 1
  fi
done

PD_PORT_LI=("$PD1_PORT" "$PD2_PORT" "$PD3_PORT")
TIKV_PORT_LI=(
  "$TIKV1_STATUS_PORT"
  "$TIKV2_STATUS_PORT"
  "$TIKV3_STATUS_PORT"
)

if ! command -v curl >/dev/null 2>&1; then
  echo 'wait_ready: curl is required' >&2
  exit 1
fi

probe() {
  curl -fsS --max-time 2 "http://127.0.0.1:$1$2" >/dev/null 2>&1
}

ready() {
  for port in "${PD_PORT_LI[@]}"; do
    probe "$port" /health || return 1
  done
  for port in "${TIKV_PORT_LI[@]}"; do
    probe "$port" /status || return 1
  done
  # The cluster is usable only once PD has elected a leader.
  curl -fsS --max-time 2 "http://127.0.0.1:${PD_PORT_LI[0]}/pd/api/v1/leader" >/dev/null 2>&1 ||
    return 1
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_ready: cluster not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps >&2 || true
    echo "wait_ready: inspect node logs with: docker compose --env-file $ENV_FILE -f $COMPOSE_FILE logs --tail=50" >&2
    exit 1
  fi
  sleep 1
done

# TiKV silently keeps the old engine when it finds classic RocksDB data.
for port in "${TIKV_PORT_LI[@]}"; do
  engine=$(curl -fsS --max-time 3 "http://127.0.0.1:$port/engine_type")
  if [[ $engine != partitioned-raft-kv ]]; then
    echo "wait_ready: TiKV on $port uses $engine, expected partitioned-raft-kv. Check the data volume." >&2
    exit 1
  fi
done
echo 'wait_ready: PD and TiKV (partitioned-raft-kv) are ready'
