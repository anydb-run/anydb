#!/usr/bin/env bash
#
# Build, lint and test the standalone pgext workspace.
#
# The repository root `.cargo/config.toml` forces
# `[unstable] build-std = ["std", "panic_abort"]` for every directory below it,
# and Cargo joins array values instead of letting a child config clear them.
# That combination is incompatible with pgrx's `panic = "unwind"` and fails
# with E0152. Cargo discovers config files from the current directory, so every
# cargo invocation below runs from `$WORK_DIR`, outside the repository, and
# points back with `--manifest-path`. `CARGO_TARGET_DIR` is likewise kept
# inside plugin/pgext/target so no artifact leaks into the root workspace.

set -euo pipefail

DIR=$(realpath -- "$(dirname -- "${BASH_SOURCE[0]}")")
WORK_DIR=${ANYDB_PGEXT_WORK_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/anydb-pgext}
MANIFEST="$DIR/Cargo.toml"

export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-nightly}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-"$DIR/target"}

fmt_pkg() {
  # `cargo fmt --all` walks the whole dependency graph, and `core/int` is a
  # member of the root workspace, so it would reformat files outside pgext/.
  # Naming the manifest keeps rustfmt on this package only.
  cargo fmt --manifest-path "$MANIFEST" "$@"
}

gen() {
  bun "$DIR/tool/genMatrix.js"
  fmt_pkg
}

lint_js() {
  (cd "$DIR/../.." && bun x oxlint plugin/pgext/tool/genMatrix.js)
}

run_isolated() {
  mkdir -p "$WORK_DIR"
  (cd "$WORK_DIR" && "$@")
}

cmd=${1:-test}
shift || true

case "$cmd" in
  gen)
    gen
    lint_js
    ;;
  build)
    gen
    run_isolated cargo build --manifest-path "$MANIFEST" "$@"
    ;;
  check)
    gen
    run_isolated cargo check --manifest-path "$MANIFEST" --all-targets --features pg_test "$@"
    ;;
  clippy)
    gen
    run_isolated cargo clippy --manifest-path "$MANIFEST" --all-targets --features pg_test "$@" -- -D warnings
    ;;
  fmt)
    fmt_pkg "$@"
    ;;
  test)
    gen
    lint_js
    run_isolated cargo pgrx test pg19 --manifest-path "$MANIFEST" "$@"
    ;;
  package)
    gen
    run_isolated cargo pgrx package --manifest-path "$MANIFEST" "$@"
    ;;
  *)
    printf 'usage: %s {gen|build|check|clippy|fmt|test|package} [args...]\n' "$0" >&2
    exit 2
    ;;
esac
