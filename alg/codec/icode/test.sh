#!/usr/bin/env bash
set -ex
cd "$(dirname "$0")"
cargo nextest run --all-features
cargo test --all-features --doc
cargo test --no-default-features
