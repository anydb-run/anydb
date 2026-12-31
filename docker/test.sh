#!/usr/bin/env bash
# Use an isolated project and volume even if the caller runs a development node.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"
export ANYDB_DATA=dev_data ANYDB1_PG_PORT=0 ANYDB1_S3_PORT=0 ANYDB1_ADMIN_PORT=0
unset COMPOSE_FILE ENV_FILE
ANYDB_POSTGRESQL_PASSWORD=$(openssl rand -hex 24)
export ANYDB_POSTGRESQL_PASSWORD PGPASSWORD="$ANYDB_POSTGRESQL_PASSWORD"

tmp_conf=""
active_project=""

now_ms() {
  local ms
  ms=$(date +%s%3N 2>/dev/null || true)
  if [[ $ms =~ ^[0-9]+$ ]]; then
    printf '%s\n' "$ms"
  else
    printf '%s000\n' "$(date +%s)"
  fi
}

compose() { docker compose -f docker-compose.yml "$@"; }

cleanup() {
  local rc=$?
  if (( rc != 0 )) && [[ -n $active_project ]]; then
    COMPOSE_PROJECT_NAME="$active_project" compose logs --no-color --tail=200 >&2 || true
  fi
  if [[ -n $active_project ]]; then
    COMPOSE_PROJECT_NAME="$active_project" compose down --volumes >/dev/null 2>&1 || true
    active_project=""
  fi
  if [[ -n $tmp_conf && -d $tmp_conf ]]; then
    rm -rf "$tmp_conf"
    tmp_conf=""
  fi
  exit "$rc"
}
trap cleanup EXIT

start() {
  compose up -d --wait --wait-timeout 150
  ./wait_ready.sh
  local addr response
  addr=$(compose port anydb 9000)
  [[ $addr == 127.0.0.1:* ]]
  response=$(curl -sS --max-time 10 -w '%{http_code}' "http://$addr/")
  [[ $response == *'<Code>AccessDenied</Code>'*403 ]] || {
    echo "expected S3 to reject unsigned requests at $addr" >&2
    return 1
  }
}

query() {
  compose exec -T -e PGPASSWORD anydb /usr/local/bin/anydb \
    --host 127.0.0.1 --port 5432 --no-tls --user anydb --database anydb \
    --format csv shell -c "$1"
}

prepare_conf() {
  local cores=$1
  if [[ $cores == default ]]; then
    if [[ -n ${base_conf_dir:-} ]]; then
      export ANYDB_CONF_DIR="$base_conf_dir"
    else
      unset ANYDB_CONF_DIR
    fi
    return
  fi
  [[ $cores =~ ^[1-9][0-9]*$ ]] || {
    echo "if277: invalid worker_core_cnt '$cores'" >&2
    exit 2
  }
  tmp_conf=$(mktemp -d)
  cp -a ./conf/. "$tmp_conf/"
  if grep -q '^worker_core_cnt:' "$tmp_conf/node.nt"; then
    sed -i -E "s/^worker_core_cnt:.*/worker_core_cnt: $cores/" "$tmp_conf/node.nt"
  else
    printf '\nworker_core_cnt: %s\n' "$cores" >>"$tmp_conf/node.nt"
  fi
  chmod 755 "$tmp_conf"
  chmod -R a+rX "$tmp_conf"
  export ANYDB_CONF_DIR="$tmp_conf"
}

run_case() {
  local cores=$1 round=$2 t0 t1 t2 ready_ms first_sql_ms
  active_project="anydb-test-$(openssl rand -hex 8)"
  export COMPOSE_PROJECT_NAME="$active_project"
  prepare_conf "$cores"

  t0=$(now_ms)
  start
  t1=$(now_ms)
  query 'CREATE TABLE check_dev (id int PRIMARY KEY)'
  t2=$(now_ms)
  ready_ms=$((t1 - t0))
  first_sql_ms=$((t2 - t1))
  echo "if277: cores=$cores round=$round ready_ms=$ready_ms first_sql_ms=$first_sql_ms"

  query 'INSERT INTO check_dev VALUES (42)'
  compose down
  start
  query 'SELECT id FROM check_dev' | grep -x 42

  compose down --volumes
  active_project=""
  if [[ -n $tmp_conf && -d $tmp_conf ]]; then
    rm -rf "$tmp_conf"
    tmp_conf=""
  fi
}

base_conf_dir=${ANYDB_CONF_DIR:-}
rounds=${IF277_ROUNDS:-1}
[[ $rounds =~ ^[1-9][0-9]*$ ]] || {
  echo "if277: invalid IF277_ROUNDS '$rounds'" >&2
  exit 2
}

if [[ -n ${IF277_CORE_LIST:-} ]]; then
  read -r -a core_li <<<"${IF277_CORE_LIST//,/ }"
elif [[ ${IF277_MATRIX:-0} == 1 ]]; then
  core_li=(1 2)
else
  core_li=(default)
fi

for cores in "${core_li[@]}"; do
  for ((round = 1; round <= rounds; round++)); do
    run_case "$cores" "$round"
  done
done
