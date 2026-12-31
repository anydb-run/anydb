#!/usr/bin/env bash
# Builds and runs a minimal consumer of the hio facade.
#
# The registry path is the release check: `cargo add hio` resolves the
# published package, while the library name stays `hio`, so the program uses
# `use hio::Runtime`. `--path` checks the same program against a local checkout
# before publication.
#
# usage: ./tool/consumerSmoke.sh [--path]

set -euo pipefail
DIR=$(realpath "$0") && DIR=${DIR%/*}
ROOT=${DIR%/*}

use_path=0
for arg in "$@"; do
  case "$arg" in
    --path) use_path=1 ;;
    -h | --help)
      echo "usage: $0 [--path]" >&2
      exit 0
      ;;
    *)
      echo "unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

work=$(mktemp -d "${TMPDIR:-/tmp}/hio-smoke.XXXXXX")
trap 'rm -rf "$work"' EXIT

cargo new --quiet "$work/hio_smoke"
cd "$work/hio_smoke"
if [ "$use_path" = 1 ]; then
  cargo add --quiet --path "$ROOT/hio"
else
  ver=$(sed -n 's/^version = "\(.*\)"/\1/p' "$ROOT/hio/Cargo.toml" | head -n 1)
  if [ -z "$ver" ]; then
    echo "cannot read hio version from $ROOT/hio/Cargo.toml" >&2
    exit 1
  fi
  cargo add --quiet "hio@$ver"
fi

cat >src/main.rs <<'RS'
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let rt = hio::Runtime::new()?;
    rt.block_on(async {
        println!("hio consumer smoke");
    });
    Ok(())
}
RS

cargo +stable build
cargo +stable run
