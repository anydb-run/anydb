# Multi-architecture minimal runtime image for AnyDB (`linux/amd64` + `linux/arm64`).
# Expects prebuilt release binaries staged at `.dist/${TARGETPLATFORM}/{anydbd,anydb}`
# by `./dist.js`. For independent source builds, use `Dockerfile.source`.

FROM gcr.io/distroless/cc-debian13:nonroot

ARG TARGETPLATFORM
ARG VERSION=0.1.0
ARG REVISION=unknown

LABEL org.opencontainers.image.title="anydb" \
      org.opencontainers.image.description="Multi-engine distributed database powered by TiKV 9 and hio" \
      org.opencontainers.image.source="https://atomgit.com/anydb/anydb" \
      org.opencontainers.image.url="https://anydb.run" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.licenses="MulanPSL-2.0"

COPY --chmod=0755 .dist/${TARGETPLATFORM}/anydbd /usr/local/bin/anydbd
COPY --chmod=0755 .dist/${TARGETPLATFORM}/anydb /usr/local/bin/anydb
WORKDIR /etc/anydb
COPY --chmod=0644 conf/anydb.nt /etc/anydb/anydb.nt
WORKDIR /

EXPOSE 5432 3306 6379 9187

USER nonroot:nonroot

ENTRYPOINT ["/usr/local/bin/anydbd"]
CMD ["-c", "/etc/anydb/anydb.nt"]
