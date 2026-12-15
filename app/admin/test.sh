#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export VALKEY_SERVER="$(command -v "${VALKEY_SERVER:-valkey-server}")"
: "${VALKEY_SERVER:?Set VALKEY_SERVER to the valkey-server executable}"
root_target="${CARGO_TARGET_DIR:-}"
export CARGO_TARGET_DIR="${root_target:-$PWD/target}"
cargo nextest run --all-features
cargo build -p anydb-admin
bin="$CARGO_TARGET_DIR/debug/anydb-admin"
"$bin" usage --help >/dev/null
dir=$(mktemp -d /tmp/anydb-admin.XXXXXXXX)
pid_li=()
cleanup() {
  for pid in "${pid_li[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" || true
  done
  rm -rf "$dir"
}
trap cleanup EXIT
printf 'user default off\nuser platform on >fixture ~* +@all\nuser publisher on >fixture-feed ~usage:* +eval +evalsha +hget +hset +hsetnx\n' > "$dir/acl"
for db in group bill; do
  socket="$dir/$db.sock"
  "$VALKEY_SERVER" --port 0 --dir "$dir" --save '' --unixsocket "$socket" --aclfile "$dir/acl" >"$dir/$db.log" &
  pid_li+=($!)
  for ((i=0; i<200; i++)); do
    [[ ! -S "$socket" ]] || break
    sleep 0.01
  done
  [[ -S "$socket" ]] || { cat "$dir/$db.log"; exit 1; }
done
group_cli() { "$bin" --socket "$dir/group.sock" "$@"; }
bill_cli() { "$bin" --socket "$dir/bill.sock" "$@"; }

export ANYDB_ADMIN_PASSWORD=fixture ANYDB_TENANT_PASSWORD=fixture-group ANYDB_READER_PASSWORD=fixture-reader
group_cli init
ANYDB_POLICY_PASSWORD=local-policy group_cli policy-password
group_cli tenant-password 42
bill_cli reader-password 42
[[ $(group_cli grant 42 paid) == true ]]
unset ANYDB_ADMIN_PASSWORD
[[ $(group_cli add 42 7 paid) == true ]]
[[ $(group_cli cpu 42 7) == 30000 ]]
[[ $(group_cli groups 42 7) == '["paid"]' ]]
[[ $(group_cli remove 42 7 paid) == true ]]
[[ $(group_cli cpu 42 7) == 10 ]]
[[ $(bill_cli usage 42 202612 --engine pg --db 1) == null ]]
if group_cli usage 42 202612 2>/dev/null || bill_cli add 42 7 paid 2>/dev/null || group_cli grant 42 paid 2>/dev/null; then
  exit 1
fi

# Publish two databases using separate credentials.
cat > "$dir/pg.json" <<'JSON'
{"name":"orders","usage":{"as_of_ms":1797000000000,"cpu_ns":28800000000000,"storage_byte":1073741824,"storage_byte_sec":2319282339840000}}
JSON
cat > "$dir/valkey.json" <<'JSON'
{"name":"cache","usage":{"as_of_ms":1797000000000,"cpu_ns":7200000000000,"storage_byte":0,"storage_byte_sec":463856467968000}}
JSON
export ANYDB_PUBLISHER_PASSWORD=fixture-feed
for engine in pg valkey; do
  [[ $(bill_cli publish 42 202612 "$engine" 1 "$dir/$engine.json") == true ]]
  [[ $(bill_cli publish 42 202612 "$engine" 1 "$dir/$engine.json") == false ]]
done
unset ANYDB_PUBLISHER_PASSWORD
[[ $(bill_cli usage 42 202612 --engine pg --db 1) == *'"orders"'* ]]
rows=$(bill_cli usage 42 202612)
[[ $rows == *'"pg:1"'* && $rows == *'"valkey:1"'* ]]
if bill_cli publish 42 202612 pg 1 "$dir/pg.json" 2>/dev/null; then
  exit 1
fi

# Optional cross-workspace test against the same disposable metadata server.
if [[ ${1:-} == --policy ]]; then
  ANYDB_ADMIN_PASSWORD=fixture group_cli set-group free 11
  [[ $(group_cli add 42 7 paid) == true ]]
  export ANYDB_POLICY_SOCKET="$dir/group.sock" ANYDB_POLICY_PASSWORD=local-policy
  unset ANYDB_READER_PASSWORD ANYDB_PUBLISHER_PASSWORD
  if [[ -z $root_target ]]; then
    unset CARGO_TARGET_DIR
  fi
  cd ../..
  cargo nextest run --all-features -p anydb_srv --test policy_live --run-ignored only
fi
