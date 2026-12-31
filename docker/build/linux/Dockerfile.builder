ARG BASE_IMAGE=rustlang/rust:nightly-trixie
FROM ${BASE_IMAGE}

ARG TARGETARCH
ARG BAZEL_VERSION=9.4.0

ENV DEBIAN_FRONTEND=noninteractive \
    RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/cache/cargo \
    CARGO_TERM_COLOR=always

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    rsync \
    patch \
    unzip \
    xz-utils \
    python3 \
    pkg-config \
    libssl-dev \
    clang \
    lld \
    libtinfo6 \
    zlib1g \
    bzip2 \
    file \
    procps \
    findutils \
    binutils \
    && rm -rf /var/lib/apt/lists/*

# Pre-install rust-src for -Z build-std=std,panic_abort.
RUN rustup component add rust-src

# Install the pinned Bazel binary matching the container architecture.
RUN set -eu; \
    case "${TARGETARCH}" in \
      amd64) bazel_arch=x86_64 ;; \
      arm64) bazel_arch=arm64 ;; \
      *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL --retry 5 --retry-all-errors --retry-delay 2 \
      -o /usr/local/bin/bazel \
      "https://github.com/bazelbuild/bazel/releases/download/${BAZEL_VERSION}/bazel-${BAZEL_VERSION}-linux-${bazel_arch}"; \
    chmod 0755 /usr/local/bin/bazel; \
    bazel --version

# Keep Bazel execution root on native Linux storage and content-addressed caches mounted from host/CI.
RUN printf '%s\n' \
    'startup --output_user_root=/work/bazel-root' \
    'common --repository_cache=/cache/bazel/repo' \
    'build --disk_cache=/cache/bazel/disk' \
    'build --compilation_mode=opt' \
    'build --copt=-O3' \
    'build --copt=-g0' \
    'build --strip=always' \
    > /etc/bazel.bazelrc

COPY --chmod=0755 linux/run.sh /usr/local/bin/anydb-docker-build

ENTRYPOINT ["/usr/local/bin/anydb-docker-build"]
