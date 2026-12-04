#!/usr/bin/env bash
# Destroy the local TiKV/PD cluster data and start a clean one.
#
#   tool/env/reset_tikv.sh              # wipe, restart and wait
#   SKIP_UP=1 tool/env/reset_tikv.sh    # wipe only
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker/docker-compose.yml}
ENV_FILE=${ENV_FILE:-$DIR/docker/.env}

if ! command -v docker >/dev/null 2>&1; then
  echo 'reset_tikv: docker is not installed' >&2
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  echo 'reset_tikv: the docker compose plugin is not installed' >&2
  exit 1
fi

# `-v` removes the named data volumes, which is the actual reset.
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" down -v --remove-orphans

if [ "${SKIP_UP:-0}" = '1' ]; then
  echo 'reset_tikv: volumes removed'
  exit 0
fi

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" up -d
"$DIR/docker/wait_ready.sh"
