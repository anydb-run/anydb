#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
server=$(command -v "${VALKEY_SERVER:-valkey-server}")
dir=$(mktemp -d /tmp/anydb-base0.XXXXXXXX)
pid_li=()
cleanup() {
  for pid in "${pid_li[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" || true
  done
  rm -rf "$dir"
}
trap cleanup EXIT
printf 'user default off\nuser platform on >fixture ~* +@all\nuser publisher on >feed ~usage:* +eval +evalsha +hget +hset +hsetnx\n' > "$dir/acl"
for name in usage site; do
  socket="$dir/$name.sock"
  "$server" --port 0 --dir "$dir" --save '' --unixsocket "$socket" --aclfile "$dir/acl" >"$dir/$name.log" &
  pid_li+=($!)
  for ((i=0;i<200;i++)); do
    [[ ! -S "$socket" ]] || break
    sleep 0.01
  done
  [[ -S "$socket" ]] || { cat "$dir/$name.log"; exit 1; }
done
export BILL_TEST_DIR="$dir"
cargo test --all-features --test import -- --ignored
