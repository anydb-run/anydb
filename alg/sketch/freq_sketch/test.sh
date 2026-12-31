#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec cargo nextest run --all-features --no-capture "$@"
