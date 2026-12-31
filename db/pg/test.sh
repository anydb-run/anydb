#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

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

# Throttle parallel rustc/linker jobs against available RAM to prevent link-step OOM.
if [[ -z ${CARGO_BUILD_JOBS:-} ]]; then
  avail_mib=$(detect_avail_mib)
  cpus=$(detect_cpus)
  if (( avail_mib > 0 )); then
    jobs=$(( avail_mib / 3072 ))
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
    shm_tmp=$(mktemp -d /dev/shm/anydb-pg-test.XXXXXX 2>/dev/null || true)
    if [[ -n $shm_tmp ]]; then
      export TMPDIR="$shm_tmp"
    fi
  fi
fi

# Keep live Cargo build units and incremental directories out of the local
# hourly cache sweep. Do not touch files or require a pre-existing target.
for profile in debug release; do
  for tree in "${CARGO_TARGET_DIR:-target}/$profile"/{build,incremental}; do
    if [[ -d $tree ]]; then
      find "$tree" -maxdepth 2 -type d -exec touch -c {} + 2>/dev/null || true
    fi
  done
done

# Run every suite on the full pass. Forward Cargo selectors so focused runs
# can skip compilation of unrelated test binaries.
if (( $# == 0 )); then
  set -- --no-fail-fast
fi
cargo nextest run --all-features --failure-output immediate \
  --status-level slow --final-status-level slow --show-progress=none "$@"
