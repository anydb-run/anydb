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

MACOS_DEPLOY_TARGET="${MACOS_DEPLOY_TARGET:-26.0}"
OUT_DIR="${OUT_DIR:-/out}"
TARGET_ARG="${1:-${TARGET:-all}}"
SMOKE_ONLY="${SMOKE_ONLY:-0}"

print_toolchain() {
  echo "=== AnyDB Cross Builder Toolchain ==="
  echo "rustc         : $(rustc --version)"
  echo "cargo         : $(cargo --version)"
  echo "zig           : $(zig version)"
  echo "cargo-zigbuild: $(cargo-zigbuild --version)"
  echo "cargo-xwin    : $(cargo-xwin --version)"
  echo "rcodesign     : $(rcodesign --version)"
  echo "SDKROOT       : ${SDKROOT:-<unset>}"
  echo "XWIN_CACHE_DIR: ${XWIN_CACHE_DIR:-<unset>}"
  echo "MACOS_DEPLOY  : ${MACOS_DEPLOY_TARGET}"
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

stage_workspace() {
  rm -rf /work/src
  mkdir -p /work/src/app
  local entry name
  for entry in /src/* /src/.[!.]* /src/..?*; do
    [ -e "${entry}" ] || [ -L "${entry}" ] || continue
    name="$(basename "${entry}")"
    [ "${name}" = "app" ] && continue
    ln -s "${entry}" "/work/src/${name}"
  done
  for entry in /src/app/* /src/app/.[!.]* /src/app/..?*; do
    [ -e "${entry}" ] || [ -L "${entry}" ] || continue
    name="$(basename "${entry}")"
    if [ "${name}" = "Cargo.lock" ]; then
      cp "${entry}" "/work/src/app/${name}"
    else
      ln -s "${entry}" "/work/src/app/${name}"
    fi
  done
}

build_one() {
  local target="$1"
  local ext="" is_macos=0

  echo ""
  echo ">>> Building ${target}"
  stage_workspace

  case "${target}" in
    aarch64-apple-darwin | x86_64-apple-darwin)
      is_macos=1
      export MACOSX_DEPLOYMENT_TARGET="${MACOS_DEPLOY_TARGET}"
      cargo zigbuild \
        -Z build-std=std,panic_abort \
        --release \
        --manifest-path /work/src/app/Cargo.toml \
        --target "${target}" \
        -p anydb_srv \
        -p anydb_cli
      ;;
    x86_64-pc-windows-msvc | aarch64-pc-windows-msvc)
      ext=".exe"
      local xwin_arch="${target%%-*}"
      local xwin_dir="/cache/xwin/${xwin_arch}"
      mkdir -p "${xwin_dir}"
      if [ ! -f "${xwin_dir}/xwin/DONE" ] && [ -f "${XWIN_CACHE_DIR}/xwin/DONE" ]; then
        local baked_arch
        baked_arch="$(head -n 1 "${XWIN_CACHE_DIR}/xwin/DONE" | tr -d '\r')"
        if [ "${baked_arch}" = "${xwin_arch}" ]; then
          cp -a "${XWIN_CACHE_DIR}/." "${xwin_dir}/"
        fi
      fi
      # Windows disables POSIX-only pg_abi while keeping all built-in Rust extensions.
      # Build server and CLI separately so feature flags do not conflict across packages.
      cargo xwin build \
        -Z build-std=std,panic_abort \
        --release \
        --manifest-path /work/src/app/Cargo.toml \
        --target "${target}" \
        --xwin-arch "${xwin_arch}" \
        --xwin-cache-dir "${xwin_dir}" \
        -p anydb_srv \
        --no-default-features \
        --features role-sql,role-kv,role-obj,role-s3,role-consensus,role-cron,role-compact,builtin_all,dns,mail_send,quic-mtls
      cargo xwin build \
        -Z build-std=std,panic_abort \
        --release \
        --manifest-path /work/src/app/Cargo.toml \
        --target "${target}" \
        --xwin-arch "${xwin_arch}" \
        --xwin-cache-dir "${xwin_dir}" \
        -p anydb_cli
      ;;
    *)
      echo "Unsupported cross target triple: ${target}" >&2
      return 1
      ;;
  esac

  local bin_dir="${CARGO_TARGET_DIR}/${target}/release"
  local dest="${OUT_DIR}/${target}"
  mkdir -p "${dest}"

  install -m 0755 "${bin_dir}/anydbd${ext}" "${dest}/anydbd${ext}"
  install -m 0755 "${bin_dir}/anydb${ext}" "${dest}/anydb${ext}"

  if [ "${is_macos}" = "1" ]; then
    echo ">>> Ad-hoc signing macOS binaries with rcodesign..."
    rcodesign sign "${dest}/anydbd"
    rcodesign sign "${dest}/anydb"
  fi

  echo ">>> Staged raw binaries in ${dest}:"
  ls -lh "${dest}/anydbd${ext}" "${dest}/anydb${ext}"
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
