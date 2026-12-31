# AnyDB

Multi-protocol distributed database powered by symmetric storage and hio, packaged on Debian 13 glibc (`gcr.io/distroless/cc-debian13:nonroot`) for full native performance and a minimal attack surface.

Includes PostgreSQL-compatible SQL, Valkey-compatible KV protocol, S3-compatible object storage, an embedded Cloudflare-compatible Workers runtime (`workerd`), and HTTP health and metrics endpoints in a single `anydbd` binary.

- Source: https://github.com/anydb-run/anydb
- Docker orchestration: https://github.com/anydb-run/docker
- Website: https://anydb.run
- License: MulanPSL-2.0

## Quick Start

```sh
mkdir -p ./data/anydb
chown 65532:65532 ./data/anydb

docker run -d --name anydb \
  -e ANYDB_POSTGRESQL_PASSWORD="change-me" \
  -p 127.0.0.1:5432:5432 \
  -p 127.0.0.1:6379:6379 \
  -p 127.0.0.1:9000:9000 \
  -p 127.0.0.1:9187:9187 \
  -v "$(pwd)/data/anydb:/var/lib/anydb" \
  anydb/anydb:latest
```

If you prefer not to run `chown`, pass your host UID and GID instead:

```sh
mkdir -p ./data/anydb

docker run -d --name anydb \
  --user "$(id -u):$(id -g)" \
  -e ANYDB_POSTGRESQL_PASSWORD="change-me" \
  -p 127.0.0.1:5432:5432 \
  -p 127.0.0.1:6379:6379 \
  -p 127.0.0.1:9000:9000 \
  -p 127.0.0.1:9187:9187 \
  -v "$(pwd)/data/anydb:/var/lib/anydb" \
  anydb/anydb:latest
```

- `5432`: PostgreSQL wire protocol (`anydb` user and database)
- `6379`: Valkey-compatible KV protocol (Redis clients; authenticate with tenant resource ID and `adb1` token)
- `9000`: S3-compatible object storage API (SigV4 signed requests required; anonymous access returns `403 AccessDenied`)
- `9187`: Admin HTTP endpoints (`/livez`, `/healthz`, `/metrics`, and admin API)

## Docker Compose

```yaml
services:
  anydb:
    image: anydb/anydb:latest
    user: "${STORAGE_USER:-65532:65532}"
    restart: unless-stopped
    ports:
      - "127.0.0.1:5432:5432"
      - "127.0.0.1:6379:6379"
      - "127.0.0.1:9000:9000"
      - "127.0.0.1:9187:9187"
    environment:
      ANYDB_POSTGRESQL_PASSWORD: "${ANYDB_POSTGRESQL_PASSWORD:?set ANYDB_POSTGRESQL_PASSWORD}"
    volumes:
      - ./data/anydb:/var/lib/anydb
      # Optional: override S3 configuration or full config directory
      # - ./s3.nt:/etc/anydb/s3.nt:ro
      # - ./conf:/etc/anydb:ro
```

## Persistent Storage and Mounts

- `/var/lib/anydb`: Persistent data directory for SQL, KV, and object storage segments. Always mount this path to a host directory or named volume so data survives container upgrades.
- `/etc/anydb`: Configuration directory containing `node.nt`, `obj.nt`, `pg.nt`, `s3.nt`, and `valkey.nt`. Mount individual files (for example `./s3.nt:/etc/anydb/s3.nt:ro` or `./valkey.nt:/etc/anydb/valkey.nt:ro`) or override the whole directory with read-only config files.

## Running User and Permissions

The container runs as `nonroot:nonroot` (`65532:65532`) by default and has no shell.

- When using a host bind mount, ensure the directory is writable by `65532:65532` (`chown 65532:65532 ./data/anydb`), or start the container with `--user "$(id -u):$(id -g)"` (or set `STORAGE_USER` in Compose).
- Named Docker volumes created by Docker can be initialized with proper ownership automatically.

## Environment Variables and Credentials

- `ANYDB_POSTGRESQL_PASSWORD` (required): Sets the password for the default PostgreSQL role `anydb`.
- Default database: `anydb`
- Default PostgreSQL user: `anydb`

To customize listen addresses, worker core counts, or storage layout, mount your own `/etc/anydb/*.nt` configuration files.

## Exposed Ports

- `5432`: PostgreSQL wire protocol (`anydb` user and database)
- `6379`: Valkey-compatible KV protocol (Redis clients; authenticate with tenant resource ID and `adb1` token)
- `9000`: S3-compatible object storage API (SigV4 signed requests required; anonymous access returns `403 AccessDenied`)
- `9187`: Admin HTTP endpoints (`/livez`, `/healthz`, `/metrics`, and admin API)
- `9200-9202/udp`: Cluster inter-node QUIC transport

## Verify

```sh
curl -fsS http://127.0.0.1:9187/healthz
psql -h 127.0.0.1 -p 5432 -U anydb -d anydb -c "SELECT version();"
```

Supported platforms: `linux/amd64` and `linux/arm64`.
