#!/usr/bin/env bash
set -euo pipefail
umask 0022

# Unset empty proxy variables so curl/cargo do not treat empty strings as proxies.
for v in HTTP_PROXY HTTPS_PROXY NO_PROXY http_proxy https_proxy no_proxy; do
  if [ -z "${!v+x}" ] || [ -z "${!v}" ]; then
    unset "${v}"
  fi
done

# Pin rustup to the toolchain baked into the image instead of floating `nightly`
# from `/src/rust-toolchain.toml`.
if [ -n "${RUST_NIGHTLY:-}" ]; then
  export RUSTUP_TOOLCHAIN="${RUST_NIGHTLY}"
fi

# Show cargo download/compile progress in CI logs (overrides .cargo/config.toml quiet=true).
export CARGO_TERM_QUIET=false

# Configure an optional crates.io sparse mirror for local builds without editing Cargo.toml.
if [ -n "${CARGO_REGISTRY_MIRROR:-}" ]; then
  mkdir -p "${CARGO_HOME:-/usr/local/cargo}"
  cat > "${CARGO_HOME:-/usr/local/cargo}/config.toml" <<EOF
[http]
multiplexing = false

[source.crates-io]
replace-with = "mirror"

[source.mirror]
registry = "${CARGO_REGISTRY_MIRROR}"
EOF
fi

PRODUCT_PREFIX="${PRODUCT_PREFIX:-anydb.pg}"
LINUX_GLIBC="${LINUX_GLIBC:-2.41}"
MACOS_DEPLOY_TARGET="${MACOS_DEPLOY_TARGET:-26.0}"
ZSTD_LEVEL="${ZSTD_LEVEL:-19}"
OUT_DIR="${OUT_DIR:-/out}"
TARGET_ARG="${1:-${TARGET:-all}}"
SMOKE_ONLY="${SMOKE_ONLY:-0}"

print_toolchain() {
  echo "=== AnyDB Builder Toolchain ==="
  echo "rustc         : $(rustc --version)"
  echo "cargo         : $(cargo --version)"
  echo "zig           : $(zig version)"
  echo "cargo-zigbuild: $(cargo-zigbuild --version)"
  echo "cargo-xwin    : $(cargo-xwin --version)"
  echo "rcodesign     : $(rcodesign --version)"
  echo "zstd          : $(zstd --version | head -n 1)"
  echo "SDKROOT       : ${SDKROOT:-<unset>}"
  echo "XWIN_CACHE_DIR: ${XWIN_CACHE_DIR:-<unset>}"
  echo "LINUX_GLIBC   : ${LINUX_GLIBC}"
  echo "MACOS_DEPLOY  : ${MACOS_DEPLOY_TARGET}"
  echo "ZSTD_LEVEL    : ${ZSTD_LEVEL}"
}

if [ "${SMOKE_ONLY}" = "1" ]; then
  print_toolchain
  test -d "${SDKROOT}"
  test -d "${XWIN_CACHE_DIR}"
  if [ -f /src/Cargo.toml ]; then
    echo ">>> Checking workspace metadata..."
    cargo metadata --manifest-path /src/Cargo.toml --no-deps --locked --format-version 1 > /dev/null
  fi
  echo "Smoke check passed."
  exit 0
fi

archive_stem_for_target() {
  local target="$1"
  case "${target}" in
    x86_64-unknown-linux-gnu) echo "${PRODUCT_PREFIX}-linux-x86_64" ;;
    aarch64-unknown-linux-gnu) echo "${PRODUCT_PREFIX}-linux-aarch64" ;;
    aarch64-apple-darwin) echo "${PRODUCT_PREFIX}-macos-aarch64" ;;
    x86_64-apple-darwin) echo "${PRODUCT_PREFIX}-macos-x86_64" ;;
    x86_64-pc-windows-msvc) echo "${PRODUCT_PREFIX}-windows-x86_64" ;;
    aarch64-pc-windows-msvc) echo "${PRODUCT_PREFIX}-windows-aarch64" ;;
    *)
      echo "Unsupported target triple: ${target}" >&2
      return 1
      ;;
  esac
}

build_one() {
  local target="$1"
  local stem archive ext="" is_macos=0 is_windows=0
  stem="$(archive_stem_for_target "${target}")"
  archive="${stem}.tar.zst"

  echo ""
  echo ">>> Building ${target} -> ${archive}"

  case "${target}" in
    *-unknown-linux-gnu)
      cargo zigbuild \
        -Z build-std=std,panic_abort \
        --release \
        --locked \
        --target "${target}.${LINUX_GLIBC}" \
        -p anydb_srv \
        -p anydb_cli
      ;;
    *-apple-darwin)
      is_macos=1
      export MACOSX_DEPLOYMENT_TARGET="${MACOS_DEPLOY_TARGET}"
      cargo zigbuild \
        -Z build-std=std,panic_abort \
        --release \
        --locked \
        --target "${target}" \
        -p anydb_srv \
        -p anydb_cli
      ;;
    *-pc-windows-msvc)
      is_windows=1
      ext=".exe"
      local xwin_arch="${target%%-*}"
      # Windows disables POSIX-only pg_abi while keeping all built-in Rust extensions.
      # Build server and CLI separately so feature flags do not conflict across packages.
      cargo xwin build \
        -Z build-std=std,panic_abort \
        --release \
        --locked \
        --target "${target}" \
        --xwin-arch "${xwin_arch}" \
        --xwin-cache-dir "${XWIN_CACHE_DIR}" \
        -p anydb_srv \
        --no-default-features \
        --features builtin_all
      cargo xwin build \
        -Z build-std=std,panic_abort \
        --release \
        --locked \
        --target "${target}" \
        --xwin-arch "${xwin_arch}" \
        --xwin-cache-dir "${XWIN_CACHE_DIR}" \
        -p anydb_cli
      ;;
    *)
      echo "Unsupported target OS in triple: ${target}" >&2
      return 1
      ;;
  esac

  local bin_dir="${CARGO_TARGET_DIR}/${target}/release"
  local stage tmp_out
  stage="$(mktemp -d)"
  trap 'rm -rf "${stage}"' RETURN

  install -m 0755 "${bin_dir}/anydbd${ext}" "${stage}/anydbd${ext}"
  install -m 0755 "${bin_dir}/anydb${ext}" "${stage}/anydb${ext}"

  if [ "${is_macos}" = "1" ]; then
    echo ">>> Ad-hoc signing macOS binaries with rcodesign..."
    rcodesign sign "${stage}/anydbd"
    rcodesign sign "${stage}/anydb"
  fi

  mkdir -p "${OUT_DIR}"
  tmp_out="${OUT_DIR}/.${archive}.tmp.$$"

  tar --sort=name --owner=0 --group=0 --numeric-owner -cf - -C "${stage}" . \
    | zstd -T0 -"${ZSTD_LEVEL}" -q -f -o "${tmp_out}"
  mv -f "${tmp_out}" "${OUT_DIR}/${archive}"

  echo ">>> Packaged ${OUT_DIR}/${archive}:"
  if [ "${is_windows}" = "1" ]; then
    ls -lh "${stage}/anydbd.exe" "${stage}/anydb.exe" "${OUT_DIR}/${archive}"
  else
    ls -lh "${stage}/anydbd" "${stage}/anydb" "${OUT_DIR}/${archive}"
  fi
}

print_toolchain

if [ "${TARGET_ARG}" = "all" ]; then
  if [ -z "${TARGETS:-}" ]; then
    echo "TARGETS environment variable is empty" >&2
    exit 1
  fi
  for t in ${TARGETS}; do
    build_one "${t}"
  done
else
  build_one "${TARGET_ARG}"
fi
