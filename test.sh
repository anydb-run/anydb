#!/usr/bin/env bash
set -euo pipefail
unset CDPATH
cd "$(dirname "${BASH_SOURCE[0]}")"

# ./test.sh                         contracts and protocol workspaces
# ./test.sh --module db/pg -p anydb_pg_proto
# ./test.sh --all-modules           root and every registered workspace
# ./test.sh -p anydb_spi_obj        original root argument forwarding
scope=focus
module=.
if (( $# == 0 )); then
  scope=default
elif [[ $1 == --module ]]; then
  if (( $# < 2 )) || [[ -z $2 ]]; then
    echo '用法  ./test.sh --module <工作区路径> [nextest 参数]' >&2
    exit 2
  fi
  module=$2
  if [[ $module == *$'\n'* ]]; then
    echo '工作区路径不能换行' >&2
    exit 2
  fi
  shift 2
elif [[ $1 == --all-modules ]]; then
  scope=all
  shift
fi

if [[ $scope == all || $module == app ]]; then
  workspaces=$(bun ./tool/cargoPathCheck.js --list)
else
  workspaces=$(bun ./tool/cargoPathCheck.js --local --list)
fi

case $scope in
  default) suite=$'.\ndb/pg\ndb/valkey\nproto/s3\nproto/dns\nproto/mail' ;;
  all) suite=$workspaces ;;
  *) suite=$module ;;
esac

while IFS= read -r module; do
  if [[ $'\n'$workspaces$'\n' != *$'\n'"$module"$'\n'* ]]; then
    printf '未登记的工作区  %s\n' "$module" >&2
    exit 2
  fi
done <<<"$suite"

if [[ -n ${CARGO_TARGET_DIR:-} ]]; then
  # The PG fixture loader rejects paths containing parent components.
  # Resolve physical paths before Cargo records OUT_DIR in test binaries.
  mkdir -p -- "$CARGO_TARGET_DIR"
  CARGO_TARGET_DIR=$(cd -P -- "$CARGO_TARGET_DIR" && pwd -P)
  export CARGO_TARGET_DIR
fi
run_workspace() (
  local module=$1
  cd -- "$module" || exit $?
  shift
  # Keep live Cargo build units and incremental directories out of the local
  # hourly cache sweep. Do not touch files or require a pre-existing target.
  for profile in debug release; do
    for tree in "${CARGO_TARGET_DIR:-target}/$profile"/{build,incremental}; do
      if [[ -d $tree ]]; then
        find "$tree" -maxdepth 2 -type d -exec touch -c {} + 2>/dev/null || true
      fi
    done
  done
  if (( $# == 0 )); then
    set -- --workspace --no-fail-fast
  fi
  # Match the existing per-workspace feature policy, notably app's optional Bazel bridge.
  case $module in
    .|db/pg|hio|hio/*) set -- --all-features "$@" ;;
  esac
  exec cargo nextest run --failure-output immediate \
    --status-level slow --final-status-level slow --show-progress=none "$@"
)

while IFS= read -r module <&3; do
  printf '\n==> %s\n' "$module" >&2
  run_workspace "$module" "$@" || {
    status=$?
    printf '工作区 %s 测试失败，退出码 %s。离线运行需提前备齐工具链与依赖缓存。\n' "$module" "$status" >&2
    exit "$status"
  }
done 3<<<"$suite"
