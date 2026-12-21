ARG BASE_IMAGE=debian:trixie-slim
FROM ${BASE_IMAGE}

ARG TARGETARCH
ARG RUST_NIGHTLY=nightly-2026-12-21
ARG ZIG_VERSION=0.17.1
ARG CARGO_ZIGBUILD_VERSION=0.25.1
ARG CARGO_XWIN_VERSION=0.25.0
ARG APPLE_CODESIGN_VERSION=0.29.0
ARG MACOS_SDK_VERSION=26.1
ARG XWIN_ARCH=x86_64,aarch64
ARG TARGETS="x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu aarch64-apple-darwin x86_64-apple-darwin x86_64-pc-windows-msvc aarch64-pc-windows-msvc"

ENV DEBIAN_FRONTEND=noninteractive \
    RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    SDKROOT=/opt/macos-sdk/MacOSX${MACOS_SDK_VERSION}.sdk \
    XWIN_CACHE_DIR=/opt/xwin \
    CARGO_TARGET_DIR=/target \
    CARGO_TERM_COLOR=always \
    PATH="/usr/local/cargo/bin:/usr/local/zig:/usr/local/bin:${PATH}"

# Optional mirror arg scoped to apt layer to preserve BuildKit cache across later overrides.
ARG APT_MIRROR=""
RUN set -eu; \
    if [ -n "${APT_MIRROR}" ]; then \
      mirror="${APT_MIRROR%/}"; \
      if [ -f /etc/apt/sources.list.d/debian.sources ]; then \
        sed -i \
          -e "s|http://deb.debian.org/debian-security|${mirror}-security|g" \
          -e "s|https://deb.debian.org/debian-security|${mirror}-security|g" \
          -e "s|http://deb.debian.org/debian|${mirror}|g" \
          -e "s|https://deb.debian.org/debian|${mirror}|g" \
          /etc/apt/sources.list.d/debian.sources; \
      elif [ -f /etc/apt/sources.list ]; then \
        sed -i \
          -e "s|http://deb.debian.org/debian-security|${mirror}-security|g" \
          -e "s|https://deb.debian.org/debian-security|${mirror}-security|g" \
          -e "s|http://deb.debian.org/debian|${mirror}|g" \
          -e "s|https://deb.debian.org/debian|${mirror}|g" \
          /etc/apt/sources.list; \
      fi; \
    fi; \
    apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      xz-utils \
      tar \
      zstd \
      clang \
      lld \
      llvm \
      nasm \
      git \
      pkg-config \
    && rm -rf /var/lib/apt/lists/*

# Install Rust nightly with rust-src (for -Z build-std) and every target triple.
ARG RUSTUP_DIST_SERVER=""
ARG RUSTUP_UPDATE_ROOT=""
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) ARCH=x86_64 ;; \
      arm64) ARCH=aarch64 ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    if [ -n "${RUSTUP_DIST_SERVER}" ]; then export RUSTUP_DIST_SERVER; fi; \
    if [ -n "${RUSTUP_UPDATE_ROOT}" ]; then export RUSTUP_UPDATE_ROOT; fi; \
    update_root="${RUSTUP_UPDATE_ROOT:-https://static.rust-lang.org/rustup}"; \
    update_root="${update_root%/}"; \
    curl --http1.1 -fsSL --retry 5 --retry-all-errors --retry-delay 2 --connect-timeout 20 \
      -o /tmp/rustup-init \
      "${update_root}/dist/${ARCH}-unknown-linux-gnu/rustup-init"; \
    chmod 0755 /tmp/rustup-init; \
    /tmp/rustup-init -y \
      --default-toolchain "${RUST_NIGHTLY}" \
      --profile minimal \
      --no-modify-path; \
    rm -f /tmp/rustup-init; \
    rustup component add rust-src; \
    for t in ${TARGETS}; do rustup target add "${t}"; done; \
    rustc --version; \
    cargo --version

# Install Zig, cargo-zigbuild, cargo-xwin, rcodesign, and macOS SDK.
ARG GH_PROXY=""
ARG ZIG_MIRROR=""
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) ARCH=x86_64 ;; \
      arm64) ARCH=aarch64 ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    gh_prefix=""; \
    if [ -n "${GH_PROXY}" ]; then gh_prefix="${GH_PROXY%/}/"; fi; \
    fetch_resume() { \
      url="$1"; \
      out="$2"; \
      attempt=1; \
      while [ "${attempt}" -le 8 ]; do \
        if curl --http1.1 -fSL -C - --connect-timeout 20 --max-time 180 -o "${out}" "${url}"; then \
          return 0; \
        fi; \
        echo ">>> Retry ${attempt}/8 for ${url}" >&2; \
        attempt=$((attempt + 1)); \
        sleep 2; \
      done; \
      return 1; \
    }; \
    \
    # Zig compiler and linker (with community mirror fallback and HTTP range resume)
    zig_tar="zig-${ARCH}-linux-${ZIG_VERSION}.tar.xz"; \
    zig_ok=0; \
    for base in \
      "${ZIG_MIRROR:+${ZIG_MIRROR%/}}" \
      "https://ziglang.org/download/${ZIG_VERSION}" \
      "https://pkg.hexops.org/zig" \
      "https://ziglang.freetls.fastly.net"; do \
      [ -z "${base}" ] && continue; \
      rm -f /tmp/zig.tar.xz; \
      echo ">>> Trying Zig download from ${base}/${zig_tar}..."; \
      if fetch_resume "${base}/${zig_tar}" /tmp/zig.tar.xz; then \
        zig_ok=1; \
        break; \
      fi; \
    done; \
    test "${zig_ok}" = "1" || { echo "Failed to download ${zig_tar} from all mirrors" >&2; exit 1; }; \
    tar -xJf /tmp/zig.tar.xz -C /usr/local; \
    rm -f /tmp/zig.tar.xz; \
    mv "/usr/local/zig-${ARCH}-linux-${ZIG_VERSION}" /usr/local/zig; \
    ln -sf /usr/local/zig/zig /usr/local/bin/zig; \
    \
    # cargo-zigbuild
    mkdir -p /tmp/zigbuild; \
    fetch_resume "${gh_prefix}https://github.com/rust-cross/cargo-zigbuild/releases/download/v${CARGO_ZIGBUILD_VERSION}/cargo-zigbuild-${ARCH}-unknown-linux-gnu.tar.xz" /tmp/zigbuild.tar.xz; \
    tar -xJf /tmp/zigbuild.tar.xz -C /tmp/zigbuild; \
    find /tmp/zigbuild -type f -name cargo-zigbuild -exec install -m 0755 {} /usr/local/bin/cargo-zigbuild \; ; \
    rm -rf /tmp/zigbuild /tmp/zigbuild.tar.xz; \
    \
    # cargo-xwin
    mkdir -p /tmp/xwin-bin; \
    fetch_resume "${gh_prefix}https://github.com/rust-cross/cargo-xwin/releases/download/v${CARGO_XWIN_VERSION}/cargo-xwin-v${CARGO_XWIN_VERSION}.${ARCH}-unknown-linux-musl.tar.gz" /tmp/xwin.tar.gz; \
    tar -xzf /tmp/xwin.tar.gz -C /tmp/xwin-bin; \
    find /tmp/xwin-bin -type f -name cargo-xwin -exec install -m 0755 {} /usr/local/bin/cargo-xwin \; ; \
    rm -rf /tmp/xwin-bin /tmp/xwin.tar.gz; \
    \
    # rcodesign for ad-hoc Mach-O signing
    mkdir -p /tmp/rcodesign; \
    fetch_resume "${gh_prefix}https://github.com/indygreg/apple-platform-rs/releases/download/apple-codesign%2F${APPLE_CODESIGN_VERSION}/apple-codesign-${APPLE_CODESIGN_VERSION}-${ARCH}-unknown-linux-musl.tar.gz" /tmp/rcodesign.tar.gz; \
    tar -xzf /tmp/rcodesign.tar.gz -C /tmp/rcodesign; \
    find /tmp/rcodesign -type f -name rcodesign -exec install -m 0755 {} /usr/local/bin/rcodesign \; ; \
    rm -rf /tmp/rcodesign /tmp/rcodesign.tar.gz; \
    \
    # macOS SDK
    mkdir -p /opt/macos-sdk; \
    fetch_resume "${gh_prefix}https://github.com/joseluisq/macosx-sdks/releases/download/${MACOS_SDK_VERSION}/MacOSX${MACOS_SDK_VERSION}.sdk.tar.xz" /tmp/macos-sdk.tar.xz; \
    tar -xJf /tmp/macos-sdk.tar.xz -C /opt/macos-sdk; \
    rm -f /tmp/macos-sdk.tar.xz; \
    test -d "${SDKROOT}"; \
    \
    zig version; \
    cargo-zigbuild --version; \
    cargo-xwin --version; \
    rcodesign --version

# Pre-warm cargo-xwin CRT and Windows SDK cache for all configured architectures.
RUN set -eu; \
    mkdir -p /opt/xwin /tmp/xwin-warm/src; \
    printf '[package]\nname = "xwin_warm"\nversion = "0.1.0"\nedition = "2024"\n' > /tmp/xwin-warm/Cargo.toml; \
    printf 'fn main() {}\n' > /tmp/xwin-warm/src/main.rs; \
    old_ifs="$IFS"; IFS=','; \
    for arch in ${XWIN_ARCH}; do \
      IFS="$old_ifs"; \
      arch="$(echo "${arch}" | tr -d '[:space:]')"; \
      [ -z "${arch}" ] && continue; \
      echo ">>> Pre-warming cargo-xwin cache for ${arch}-pc-windows-msvc..."; \
      CARGO_TARGET_DIR=/tmp/xwin-warm/target \
        cargo xwin build --manifest-path /tmp/xwin-warm/Cargo.toml \
        --target "${arch}-pc-windows-msvc" \
        --xwin-arch "${arch}" \
        --xwin-cache-dir "${XWIN_CACHE_DIR}"; \
      IFS=','; \
    done; \
    IFS="$old_ifs"; \
    rm -rf /tmp/xwin-warm; \
    ls -la "${XWIN_CACHE_DIR}"

COPY entrypoint.sh /usr/local/bin/anydb-build
RUN chmod 0755 /usr/local/bin/anydb-build

WORKDIR /src
ENTRYPOINT ["/usr/local/bin/anydb-build"]
