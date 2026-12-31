#!/usr/bin/env bash

set -e
DIR=$(realpath $0) && DIR=${DIR%/*}
cd $DIR
set -x
if command -v bun >/dev/null 2>&1; then
  bun test test/roleMatrix.test.js
  bun roleMatrix.js --plan
else
  echo "SKIP: bun not found; skipping roleMatrix checks (bun test test/roleMatrix.test.js, bun roleMatrix.js --plan)" >&2
fi
cargo tree --locked --offline --manifest-path ../db/valkey/Cargo.toml -p anydb_valkey_lua --edges normal --prefix none >/dev/null
cargo tree --locked --offline --manifest-path Cargo.toml -p anydb_valkey_lua --edges normal --prefix none >/dev/null
# --all-features
cargo nextest run --failure-output immediate --status-level slow --final-status-level slow --show-progress=none
