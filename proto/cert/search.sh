#!/usr/bin/env bash
set -e
DIR=$(realpath "$0") && DIR=${DIR%/*}
cd "$DIR"
exec rg -n "$@"
