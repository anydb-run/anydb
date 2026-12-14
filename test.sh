#!/usr/bin/env bash

set -e
DIR=$(realpath $0) && DIR=${DIR%/*}
cd $DIR
# The parser and binder recursion guards reject input at a 2 MiB stack budget,
# so their tests need a worker stack larger than that to observe the guard
# instead of overflowing the test thread first.
export RUST_MIN_STACK=${RUST_MIN_STACK:-8388608}
# An hourly user-level cache cleaner removes target/{debug,release}/build
# unit directories idle for an hour even while a build is running. Refresh
# their mtimes so a long test run cannot lose artifacts that cargo still
# considers fresh; only directory mtimes change, so cargo rebuilds the same
# units as it would without this guard.
for profile in debug release; do
  find "target/$profile/build" -mindepth 2 -maxdepth 2 -type d \
    -exec touch {} + 2>/dev/null || true
done
for path in target/debug/incremental* target/release/incremental*; do
  if [ -d "$path" ]; then
    touch "$path"
  fi
done
set -x
# `--all-features` keeps feature-gated suites (mariadb, valkey, cold_tier) in
# the run instead of silently skipping `required-features` test targets.
cargo nextest run --all-features --failure-output immediate --status-level slow --final-status-level slow --show-progress=none
