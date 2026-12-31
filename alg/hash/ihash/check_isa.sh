#!/usr/bin/env bash
# Verify clippy across all supported feature sets, targets, and hardware SIMD tiers.

set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
cd "$DIR"

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/ihash_isa_target}"

CLEAN=0
if [ "${1:-}" = "--clean" ]; then
  CLEAN=1
fi

check_clippy() {
  local label=$1
  local rustflags=$2
  shift 2
  echo "=== clippy: $label ==="
  if [ -n "$rustflags" ]; then
    RUSTFLAGS="$rustflags" cargo +nightly clippy -p ihash "$@" -- -D warnings -W clippy::absolute_paths
  else
    env -u RUSTFLAGS cargo +nightly clippy -p ihash "$@" -- -D warnings -W clippy::absolute_paths
  fi
}

check_clippy "host default (std)" "" --tests --all-targets
check_clippy "host std+cpu" "" --lib --features cpu
check_clippy "host std+c" "" --lib --features c
check_clippy "host default all-features" "" --tests --all-targets --all-features
check_clippy "host no_std" "" --lib --no-default-features --config 'unstable.build-std=["core"]'
check_clippy "host no_std+cpu" "" --lib --no-default-features --features cpu --config 'unstable.build-std=["core"]'
check_clippy "host no_std+c" "" --lib --no-default-features --features c --config 'unstable.build-std=["core"]'

check_aarch64_target() {
  local target=$1
  for feat in "-aes" "+aes,+neon"; do
    check_clippy "$target [$feat] default (std)" "-C target-feature=$feat" \
      --target "$target" --lib
    check_clippy "$target [$feat] all-features" "-C target-feature=$feat" \
      --target "$target" --tests --all-targets --all-features
    check_clippy "$target [$feat] no_std" "-C target-feature=$feat" \
      --target "$target" --lib --no-default-features --config 'unstable.build-std=["core"]'
    check_clippy "$target [$feat] no_std+cpu,c" "-C target-feature=$feat" \
      --target "$target" --lib --no-default-features --features cpu,c --config 'unstable.build-std=["core"]'
  done
}

if [ "$(uname -s)-$(uname -m)" = "Darwin-arm64" ]; then
  check_aarch64_target "aarch64-apple-darwin"
fi
check_aarch64_target "aarch64-unknown-linux-gnu"

for feat in \
  "-aes" \
  "+aes,+sse2,-avx" \
  "+aes,+avx,+sse2,-avx2,-vaes" \
  "+aes,+avx2,-vaes,-avx512f" \
  "+aes,+avx2,+vaes,-avx512f" \
  "+aes,+avx2,+vaes,+avx512f"; do
  check_clippy "x86_64 [$feat] default (std)" "-C target-feature=$feat" \
    --target x86_64-unknown-linux-gnu --lib
  check_clippy "x86_64 [$feat] all-features" "-C target-feature=$feat" \
    --target x86_64-unknown-linux-gnu --tests --all-targets --all-features
  check_clippy "x86_64 [$feat] no_std" "-C target-feature=$feat" \
    --target x86_64-unknown-linux-gnu --lib --no-default-features --config 'unstable.build-std=["core"]'
  check_clippy "x86_64 [$feat] no_std+cpu,c" "-C target-feature=$feat" \
    --target x86_64-unknown-linux-gnu --lib --no-default-features --features cpu,c --config 'unstable.build-std=["core"]'
done

for feat in "-aes" "+aes,+sse2,-avx" "+aes,+avx,+sse2,-avx2,-vaes" "+aes,+avx2,+vaes"; do
  check_clippy "i686 [$feat] default (std)" "-C target-feature=$feat" \
    --target i686-unknown-linux-gnu --lib
  check_clippy "i686 [$feat] all-features" "-C target-feature=$feat" \
    --target i686-unknown-linux-gnu --lib --all-features
  check_clippy "i686 [$feat] no_std" "-C target-feature=$feat" \
    --target i686-unknown-linux-gnu --lib --no-default-features \
    --config 'unstable.build-std=["core"]'
  check_clippy "i686 [$feat] no_std+cpu,c" "-C target-feature=$feat" \
    --target i686-unknown-linux-gnu --lib --no-default-features --features cpu,c \
    --config 'unstable.build-std=["core"]'
done

check_clippy "wasm32 no_std" "" \
  --target wasm32-unknown-unknown --lib --no-default-features \
  --config 'unstable.build-std=["core"]'
check_clippy "wasm32 no_std+cpu,c" "" \
  --target wasm32-unknown-unknown --lib --no-default-features --features cpu,c \
  --config 'unstable.build-std=["core"]'

if [ "$CLEAN" -eq 1 ]; then
  rm -rf "$CARGO_TARGET_DIR"
fi

echo "ALL_ISA_CHECKS_OK"
