#!/usr/bin/env bash
set -e
DIR=$(realpath "$0") && DIR=${DIR%/*}
cd "$DIR"
bun test --timeout 30000
bunx oxlint package
bunx knip --no-progress
