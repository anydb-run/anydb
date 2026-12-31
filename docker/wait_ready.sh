#!/usr/bin/env bash
# Probe the actual published port, including overrides from the calling shell.
set -euo pipefail
dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
compose=(docker compose --env-file "${ENV_FILE:-$dir/.env}" -f "${COMPOSE_FILE:-$dir/docker-compose.yml}")
deadline=$((SECONDS + ${WAIT_TIMEOUT:-180}))

ready() {
  local addr
  addr=$("${compose[@]}" port anydb 9187 2>/dev/null) || return 1
  [[ $addr == 127.0.0.1:* ]] || return 1
  for path in livez healthz; do
    [[ $(curl -fsS --max-time 2 "http://$addr/$path" 2>/dev/null) == ok ]] || return 1
  done
}

until ready; do
  if (( SECONDS >= deadline )); then
    echo 'wait_ready: development node not ready' >&2
    "${compose[@]}" ps >&2 || true
    exit 1
  fi
  sleep 1
done
echo 'wait_ready: development node is ready'
