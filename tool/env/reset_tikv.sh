#!/usr/bin/env bash
# Destroy the local TiKV/PD cluster data and start a clean one.
#
#   tool/env/reset_tikv.sh              # wipe, restart and wait
#   SKIP_UP=1 tool/env/reset_tikv.sh    # wipe only
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker/docker-compose.yml}
ENV_FILE=${ENV_FILE:-$DIR/docker/.env}

# A shell configured for another Compose project must never reset its volumes.
if [[ ! "$COMPOSE_FILE" -ef "$DIR/docker/docker-compose.yml" || \
      "${COMPOSE_PROJECT_NAME:-anydb-tikv}" != anydb-tikv ]]; then
  echo 'reset_tikv: refusing to reset a different Compose project' >&2
  exit 1
fi

if ! command -v docker >/dev/null 2>&1; then
  echo 'reset_tikv: docker is not installed' >&2
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  echo 'reset_tikv: the docker compose plugin is not installed' >&2
  exit 1
fi

cluster_compose() {
  docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "$@"
}

# Resolve both release images before removing any cluster volumes.
if [ "${SKIP_UP:-0}" != '1' ]; then
  cluster_compose pull --policy always
fi

cluster_compose down -v --remove-orphans

if [ "${SKIP_UP:-0}" = '1' ]; then
  echo 'reset_tikv: volumes removed'
  exit 0
fi

cluster_compose up -d --pull never
"$DIR/docker/wait_ready.sh"
