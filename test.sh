#!/usr/bin/env bash

set -e
DIR=$(realpath $0) && DIR=${DIR%/*}
cd $DIR
set -x
# `--all-features` keeps feature-gated suites (mariadb, valkey, cold_tier) in
# the run instead of silently skipping `required-features` test targets.
cargo nextest run --all-features --failure-output immediate --status-level slow --final-status-level slow --show-progress=none
