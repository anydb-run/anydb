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

detect_avail_mib() {
  local key rest val mem_total=0
  if [[ -r /proc/meminfo ]]; then
    while IFS=':' read -r key rest; do
      case $key in
        MemAvailable)
          read -r val _ <<<"$rest"
          if [[ $val =~ ^[0-9]+$ ]]; then
            echo $(( val / 1024 ))
            return 0
          fi
          ;;
        MemTotal)
          read -r val _ <<<"$rest"
          if [[ $val =~ ^[0-9]+$ ]]; then
            mem_total=$(( val / 1024 ))
          fi
          ;;
      esac
    done < /proc/meminfo
    if (( mem_total > 0 )); then
      echo $(( mem_total / 2 ))
      return 0
    fi
  elif command -v sysctl >/dev/null 2>&1; then
    local pagesize=4096 avail_pages=0 mem_bytes=0
    pagesize=$(sysctl -n hw.pagesize 2>/dev/null || echo 4096)
    if command -v vm_stat >/dev/null 2>&1 && command -v awk >/dev/null 2>&1; then
      avail_pages=$(vm_stat 2>/dev/null | awk '
        /Pages free:|Pages inactive:|Pages purgeable:/ {
          gsub(/\./, "", $NF)
          if ($NF ~ /^[0-9]+$/) sum += $NF
        }
        END { print sum + 0 }
      ' || echo 0)
      if [[ $pagesize =~ ^[0-9]+$ && $avail_pages =~ ^[0-9]+$ ]] && (( avail_pages > 0 )); then
        echo $(( avail_pages * pagesize / 1024 / 1024 ))
        return 0
      fi
    fi
    mem_bytes=$(sysctl -n hw.memsize 2>/dev/null || echo 0)
    if [[ $mem_bytes =~ ^[0-9]+$ ]] && (( mem_bytes > 0 )); then
      echo $(( mem_bytes / 1024 / 1024 / 2 ))
      return 0
    fi
  fi
  echo 0
}

detect_cpus() {
  local count=0 line
  if command -v nproc >/dev/null 2>&1; then
    count=$(nproc 2>/dev/null || echo 0)
  elif [[ -r /proc/cpuinfo ]]; then
    while IFS= read -r line; do
      case $line in
        processor[[:space:]]*:*) count=$(( count + 1 )) ;;
      esac
    done < /proc/cpuinfo
  elif command -v sysctl >/dev/null 2>&1; then
    count=$(sysctl -n hw.ncpu 2>/dev/null || echo 0)
  fi
  if [[ ! $count =~ ^[0-9]+$ ]] || (( count < 1 )); then
    count=4
  fi
  echo "$count"
}

# Throttle parallel rustc/linker jobs against available RAM to avoid link-step OOM.
if [[ -z ${CARGO_BUILD_JOBS:-} ]]; then
  mb_per_job=2560
  if [[ $'\n'$suite$'\n' == *$'\ndb/pg\n'* || $'\n'$suite$'\n' == *$'\napp\n'* ]]; then
    mb_per_job=3072
  fi
  avail_mib=$(detect_avail_mib)
  cpus=$(detect_cpus)
  if (( avail_mib > 0 )); then
    jobs=$(( avail_mib / mb_per_job ))
    if (( jobs < 1 )); then
      jobs=1
    elif (( jobs > cpus )); then
      jobs=$cpus
    fi
    export CARGO_BUILD_JOBS=$jobs
  fi
fi

shm_tmp=""
cleanup_tmp() {
  if [[ -n ${shm_tmp:-} ]] && command -v rm >/dev/null 2>&1; then
    rm -rf -- "$shm_tmp" || true
  fi
}
trap cleanup_tmp EXIT
trap 'cleanup_tmp; exit 130' INT
trap 'cleanup_tmp; exit 143' TERM

# Use /dev/shm for compiler/test temp files when more than 4 GiB is free.
if [[ -d /dev/shm && -w /dev/shm ]] \
  && command -v df >/dev/null 2>&1 \
  && command -v awk >/dev/null 2>&1 \
  && command -v mktemp >/dev/null 2>&1; then
  shm_avail_kib=$(LC_ALL=C df -Pk /dev/shm 2>/dev/null | awk 'NR==2 && $4 ~ /^[0-9]+$/ { print $4 }' || true)
  if [[ ${shm_avail_kib:-0} =~ ^[0-9]+$ ]] && (( shm_avail_kib > 4194304 )); then
    shm_tmp=$(mktemp -d /dev/shm/anydb-test.XXXXXX 2>/dev/null || true)
    if [[ -n $shm_tmp ]]; then
      export TMPDIR="$shm_tmp"
    fi
  fi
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
