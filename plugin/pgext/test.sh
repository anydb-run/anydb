#!/usr/bin/env bash
#
# Thin wrapper: run the isolated pgrx test suite through build.sh.

set -euo pipefail

DIR=$(realpath -- "$(dirname -- "${BASH_SOURCE[0]}")")
exec "$DIR/build.sh" test "$@"
