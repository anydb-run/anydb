#!/usr/bin/env bash
set -euo pipefail

mkdir -p \
  /work/src \
  /work/bazel-root \
  /cache/target \
  /cache/cargo \
  /cache/bazel/disk \
  /cache/bazel/repo \
  /out

export CARGO_HOME=/cache/cargo
export CARGO_PROFILE_RELEASE_LTO="${CARGO_PROFILE_RELEASE_LTO:-thin}"
if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
  export CARGO_PROFILE_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-1}"
else
  export CARGO_PROFILE_RELEASE_CODEGEN_UNITS="${CARGO_PROFILE_RELEASE_CODEGEN_UNITS:-16}"
fi

# Sync source trees into native Linux /work/src without modifying host checkouts.
rsync -a --delete \
  --exclude='.git' \
  --exclude='**/.git' \
  --exclude='target' \
  --exclude='**/target' \
  --exclude='/worker/workerd' \
  --include='**/src/i18n' \
  --include='**/src/i18n/**' \
  --exclude='i18n' \
  --exclude='.env*' \
  --exclude='**/.env*' \
  --exclude='node_modules' \
  --exclude='**/node_modules' \
  --exclude='.codegraph' \
  --exclude='**/.codegraph' \
  --exclude='/dist' \
  --exclude='/docker' \
  --exclude='/issue' \
  --exclude='/sh' \
  --exclude='/skill' \
  --exclude='.cargo/credentials*' \
  --exclude='**/.cargo/credentials*' \
  /src-anydb/ /work/src/

mkdir -p /work/src/worker/workerd
rsync -a --delete \
  --exclude='.git' \
  --exclude='target' \
  --exclude='**/target' \
  --exclude='/bazel-*' \
  --exclude='.env*' \
  --exclude='**/.env*' \
  --exclude='node_modules' \
  --exclude='**/node_modules' \
  --exclude='.codegraph' \
  --exclude='**/.codegraph' \
  --exclude='.cargo/credentials*' \
  --exclude='**/.cargo/credentials*' \
  /src-workerd/ /work/src/worker/workerd/

# Ensure the toolchain declared by rust-toolchain.toml is ready with rust-src.
cd /work/src
if ! rustup component list --installed 2>/dev/null | grep -q '^rust-src'; then
  rustup toolchain install --profile minimal --no-self-update
  rustup component add rust-src
fi

target="$(rustc -vV | sed -n 's/^host: //p')"
lld_flags="-C link-arg=-fuse-ld=lld -C link-arg=-Wl,--gc-sections -C link-arg=-Wl,--icf=safe -C link-arg=-Wl,--allow-multiple-definition"
case "${target}" in
  x86_64-unknown-linux-gnu)
    export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS:+${CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS} }-C target-cpu=x86-64-v3 -C target-feature=+aes,+pclmulqdq,+adx ${lld_flags}"
    ;;
  aarch64-unknown-linux-gnu)
    export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS="${CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS:+${CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS} }-C target-feature=+aes,+sha2,+neon ${lld_flags}"
    ;;
  *)
    export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }${lld_flags}"
    ;;
esac
cargo build \
  --target "${target}" \
  --manifest-path /work/src/app/Cargo.toml \
  --target-dir /cache/target \
  -Z build-std=std,panic_abort \
  --release \
  -p anydb_srv --features anydb_srv/worker_workerd \
  -p anydb_cli

install -m 0755 "/cache/target/${target}/release/anydbd" /out/anydbd
install -m 0755 "/cache/target/${target}/release/anydb" /out/anydb
# Strip C++ symbols pulled in from static libanydb_workerd.a while keeping .note.ABI-tag.
strip --strip-all --remove-section=.comment /out/anydbd /out/anydb

# Shut down the Bazel daemon cleanly so no stale locks remain in /work/bazel-root.
(cd /work/src/worker/workerd && bazel shutdown) || true
