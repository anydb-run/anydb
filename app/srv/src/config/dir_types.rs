//! Multi-file `.nt` configuration directory schemas and resolved service types (`P07`).

use std::{net::SocketAddr, path::PathBuf};

use hio_conn::TlsMode;
use serde::Deserialize;

use crate::{
  config::{
    cli::parse_tls_mode,
    file::{AutoIdFileCfg, NvmeFileCfg, StorageFileCfg, UsageFileCfg},
  },
  error::{Error, Result},
};

/// Default upper bound on `K + M` parity width unless explicitly widened.
pub const DEFAULT_EC_MAX_WIDTH: u8 = 32;
/// Hard ceiling on `K + M` parity width representable in `u8`.
pub const HARD_EC_MAX_WIDTH: u8 = u8::MAX;
/// Default erasure stripe width in bytes when omitted from a pool definition.
pub const DEFAULT_POOL_STRIPE_BYTE: usize = 65_536;
/// Default pool placement weight when omitted from a pool definition.
pub const DEFAULT_POOL_WEIGHT: u64 = 100;
/// Default storage tier assigned to newly configured object pools.
pub const DEFAULT_POOL_TIER: &str = "standard";

/// Parses and validates an erasure-coding specification formatted as `K+M`.
///
/// Accepts `1+0` (direct/single copy) and `K+M` with `K >= 1` up to `K + M <= 32`
/// by default, or `<= 255` when `allow_wide_ec` is explicitly enabled.
///
/// # Errors
///
/// Returns [`Error::Invalid`] on malformed syntax, `K == 0`, arithmetic overflow,
/// or width exceeding the active cap.
pub fn parse_ec_km(raw: &str, allow_wide_ec: bool) -> Result<(u8, u8)> {
  let trimmed = raw.trim();
  let (k_str, m_str) = trimmed
    .split_once('+')
    .ok_or_else(|| Error::Invalid(format!("invalid ec `{raw}`: expected `K+M`")))?;
  if m_str.contains('+') {
    return Err(Error::Invalid(format!(
      "invalid ec `{raw}`: expected single `+` separator"
    )));
  }
  let ec_k = k_str
    .trim()
    .parse::<u16>()
    .map_err(|_| Error::Invalid(format!("invalid ec data shard count in `{raw}`")))?;
  let ec_m = m_str
    .trim()
    .parse::<u16>()
    .map_err(|_| Error::Invalid(format!("invalid ec parity shard count in `{raw}`")))?;
  if ec_k == 0 {
    return Err(Error::Invalid(format!(
      "invalid ec `{raw}`: data shard count K must be at least 1"
    )));
  }
  let total = ec_k
    .checked_add(ec_m)
    .ok_or_else(|| Error::Invalid(format!("invalid ec `{raw}`: K+M overflow")))?;
  let hard_cap = u16::from(HARD_EC_MAX_WIDTH);
  if total > hard_cap {
    return Err(Error::Invalid(format!(
      "invalid ec `{raw}`: K+M={total} exceeds hard limit {hard_cap}"
    )));
  }
  let default_cap = u16::from(DEFAULT_EC_MAX_WIDTH);
  if !allow_wide_ec && total > default_cap {
    return Err(Error::Invalid(format!(
      "invalid ec `{raw}`: K+M={total} exceeds default limit {default_cap} without allow_wide_ec: true"
    )));
  }
  let k_u8 =
    u8::try_from(ec_k).map_err(|_| Error::Invalid(format!("invalid ec `{raw}`: K exceeds u8")))?;
  let m_u8 =
    u8::try_from(ec_m).map_err(|_| Error::Invalid(format!("invalid ec `{raw}`: M exceeds u8")))?;
  Ok((k_u8, m_u8))
}

/// Nested TLS block usable inside `node.nt` and per-module `.nt` files.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsSectionCfg {
  /// TLS requirement level (`disabled`, `allow`, `require`).
  pub mode: Option<String>,
  /// Path to the PEM certificate chain.
  pub cert: Option<String>,
  /// Path to the PEM private key.
  pub key: Option<String>,
}

/// Resolved TLS settings after inheriting `node.nt` defaults and per-module overrides.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResolvedTlsCfg {
  /// Effective TLS requirement level.
  pub mode: TlsMode,
  /// Effective PEM certificate path.
  pub cert: Option<PathBuf>,
  /// Effective PEM private key path.
  pub key: Option<PathBuf>,
}

impl ResolvedTlsCfg {
  /// Resolves an optional module TLS override on top of `base`, enforcing cert/key
  /// presence when TLS listeners or `require` mode are configured.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Invalid`] if `mode` is invalid or required TLS credentials are missing.
  pub fn resolve_with(
    base: &Self,
    over: Option<&TlsSectionCfg>,
    has_tls_listen: bool,
    scope: &str,
  ) -> Result<Self> {
    let mode = match over.and_then(|s| s.mode.as_deref()) {
      Some(raw) => parse_tls_mode(raw)?,
      None => base.mode,
    };
    let cert = over
      .and_then(|s| s.cert.as_ref())
      .map(PathBuf::from)
      .or_else(|| base.cert.clone());
    let key = over
      .and_then(|s| s.key.as_ref())
      .map(PathBuf::from)
      .or_else(|| base.key.clone());

    if has_tls_listen && mode == TlsMode::Disabled {
      return Err(Error::Invalid(format!(
        "{scope} tls_listen requires tls mode `allow` or `require`"
      )));
    }
    if (has_tls_listen || mode == TlsMode::Require) && (cert.is_none() || key.is_none()) {
      return Err(Error::Invalid(format!(
        "{scope} TLS configuration requires both cert and key"
      )));
    }
    Ok(Self { mode, cert, key })
  }
}

/// Consensus and cluster-membership sub-section inside `node.nt`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsensusDirCfg {
  /// Seed endpoint list for cluster bootstrap or join.
  pub seed_li: Option<Vec<String>>,
  /// Witness endpoint list (`node_id@ip:port` or `ip:port`).
  pub witness_li: Option<Vec<String>>,
  /// Consensus peer list (`node_id@ip:port`).
  pub consensus_peer_li: Option<Vec<String>>,
  /// Whether this node starts as a non-voting consensus learner.
  pub learner: Option<bool>,
  /// Authority lease TTL in milliseconds.
  pub lease_ttl_ms: Option<u64>,
  /// Consensus heartbeat interval in milliseconds.
  pub heartbeat_ms: Option<u64>,
  /// Consensus election timeout in milliseconds.
  pub election_timeout_ms: Option<u64>,
  /// Initial shard count allocated during bootstrap.
  pub shard_count: Option<u32>,
  /// Explicit shard identifiers hosted at startup.
  pub init_shard_li: Option<Vec<u64>>,
}

/// Required `node.nt` configuration describing node identity, storage paths, and cluster transport.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NodeDirCfg {
  /// Unique numeric cluster node identifier.
  pub node_id: Option<u32>,
  /// Worker core count.
  pub worker_core_cnt: Option<usize>,
  /// Comma-separated CPU core pins for worker threads.
  pub pin_cpu_li: Option<String>,
  /// Local data directory.
  pub data_dir: Option<String>,
  /// Logical keyspace prefix.
  pub keyspace_prefix: Option<String>,
  /// Whether missing keyspace prefixes are auto-created on first connect.
  pub auto_create_keyspace: Option<bool>,
  /// Admin HTTP listener address.
  pub admin_listen: Option<String>,
  /// Local admin Unix socket path (`init` / `recover-root`).
  pub admin_uds: Option<String>,
  /// Node HMAC signing key path.
  pub node_key: Option<String>,
  /// Local protocol Unix socket directory.
  pub uds_dir: Option<String>,
  /// Inter-node consensus/replication listener address.
  pub peer_listen: Option<String>,
  /// Comma-separated cluster peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Nested shared TLS settings inherited by role `.nt` files unless overridden.
  pub tls: Option<TlsSectionCfg>,
  /// Top-level TLS mode alias in `node.nt`.
  pub tls_mode: Option<String>,
  /// Top-level TLS certificate alias in `node.nt`.
  pub tls_cert: Option<String>,
  /// Top-level TLS private key alias in `node.nt`.
  pub tls_key: Option<String>,
  /// Embedded consensus and shard bootstrap settings.
  pub consensus: Option<ConsensusDirCfg>,
  /// Storage runtime and QoS settings.
  pub storage: Option<StorageFileCfg>,
  /// Auto-increment cache tuning.
  pub autoid: Option<AutoIdFileCfg>,
  /// Usage flush intervals and retention windows.
  pub usage: Option<UsageFileCfg>,
  /// Graceful drain window in milliseconds.
  pub shutdown_grace_ms: Option<u64>,
  /// Explicit KV role enable override when no explicit `--roles` list is passed.
  pub kv_enabled: Option<bool>,
  /// Explicit consensus role enable override when no explicit `--roles` list is passed.
  pub consensus_enabled: Option<bool>,
  /// Peer KV endpoints for cross-node routing.
  pub kv_peer_li: Option<Vec<String>>,
  /// Peer object-store endpoints.
  pub obj_peer_li: Option<Vec<String>>,
}

/// One erasure-coded object storage pool inside `obj.nt`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PoolDirCfg {
  /// Pool identifier name.
  pub name: String,
  /// Erasure-coding specification `K+M` (e.g. `"1+0"`, `"1+2"`, `"4+2"`).
  pub ec: String,
  /// Allows wide erasure coding (`K + M > 32`, up to `255`).
  pub allow_wide_ec: Option<bool>,
  /// Stripe unit size in bytes.
  pub stripe_byte: Option<usize>,
  /// Relative placement weight.
  pub weight: Option<u64>,
  /// Storage tier label (defaults to `"standard"`).
  pub tier: Option<String>,
}

/// Resolved erasure-coded pool specification validated at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolCfg {
  /// Pool identifier name.
  pub name: String,
  /// Data shard count (`K`).
  pub ec_k: u8,
  /// Parity shard count (`M`).
  pub ec_m: u8,
  /// Stripe unit size in bytes.
  pub stripe_byte: usize,
  /// Placement weight.
  pub weight: u64,
  /// Storage tier label.
  pub tier: String,
}

/// Optional `obj.nt` configuration for physical NVMe drives and initial EC pools.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ObjDirCfg {
  /// Explicit toggle; defaults to `true` when `obj.nt` is present.
  pub enabled: Option<bool>,
  /// Local physical NVMe paths/devices.
  pub nvme_li: Option<Vec<NvmeFileCfg>>,
  /// Initial object storage pools.
  pub pool_li: Option<Vec<PoolDirCfg>>,
  /// Additional remote object endpoints.
  pub obj_peer_li: Option<Vec<String>>,
}

/// Optional `pg.nt` configuration for the PostgreSQL wire listener.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PgDirCfg {
  /// Explicit toggle; defaults to `true` when `pg.nt` is present.
  pub enabled: Option<bool>,
  /// Plaintext TCP listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Local Unix socket directory override.
  pub uds_dir: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
  /// Default statement timeout ceiling in milliseconds.
  pub default_org_timeout: Option<u64>,
}

/// One S3 storage class entry mapped in `s3.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct S3StorageClassDirCfg {
  /// Storage class name (e.g. `"STANDARD"`, `"GLACIER"`).
  pub name: String,
  /// Backing object pool name.
  pub pool: Option<String>,
  /// Optional inline erasure-coding override `K+M`.
  pub ec: Option<String>,
  /// Allows wide EC when `ec` overrides `K + M > 32`.
  pub allow_wide_ec: Option<bool>,
}

/// Optional `s3.nt` configuration for the S3 object gateway.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct S3DirCfg {
  /// Explicit toggle; defaults to `true` when `s3.nt` is present.
  pub enabled: Option<bool>,
  /// Primary S3 HTTP listener alias.
  pub listen: Option<String>,
  /// Explicit plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated HTTPS TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
  /// Default S3 region name.
  pub region: Option<String>,
  /// Virtual-host base domains accepted by the gateway.
  pub virtual_host_domain_li: Option<Vec<String>>,
  /// Inline object threshold before erasure-coded chunking.
  pub inline_max_byte: Option<usize>,
  /// Pack volume target size in bytes for small-object packing.
  pub pack_volume_byte: Option<usize>,
  /// Configured S3 storage class mappings.
  pub storage_class_li: Option<Vec<S3StorageClassDirCfg>>,
}

/// Optional `valkey.nt` configuration for listener and KV store limits.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValkeyDirCfg {
  /// Explicit toggle; defaults to `true` when `valkey.nt` is present.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
  /// Largest inline value before chunking.
  pub inline_value_max_byte: Option<usize>,
  /// Versions reclaimed per GC batch.
  pub gc_batch_size: Option<usize>,
  /// Maximum logical database count (`0` unbounded).
  pub max_databases: Option<u64>,
  /// Logical memory limit in bytes (`0` disables eviction).
  pub maxmemory: Option<u64>,
  /// Eviction policy when `maxmemory` is reached.
  pub maxmemory_policy: Option<String>,
  /// Keyspace notification flags.
  pub notify_keyspace_events: Option<String>,
}

/// Optional listener config shared by `mariadb.nt` and `oracle.nt`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProtocolDirCfg {
  /// Explicit toggle; defaults to `true` when the `.nt` file is present.
  pub enabled: Option<bool>,
  /// Plaintext listener address.
  pub plain_listen: Option<String>,
  /// Dedicated TLS listener address.
  pub tls_listen: Option<String>,
  /// Independent TLS override inheriting `node.nt` TLS defaults.
  pub tls: Option<TlsSectionCfg>,
}

/// Optional `compact.nt` configuration for stateless compaction/GC nodes.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompactDirCfg {
  /// Explicit toggle; defaults to `true` when `compact.nt` is present.
  pub enabled: Option<bool>,
  /// Local scratch directory used by subcompaction sorting.
  pub work_dir: Option<String>,
  /// Poll interval in milliseconds.
  pub poll_ms: Option<u64>,
  /// Lease heartbeat interval in milliseconds.
  pub heartbeat_ms: Option<u64>,
  /// Lease expiration window in milliseconds.
  pub lease_timeout_ms: Option<u64>,
  /// GC grace period before deleting obsolete SSTs.
  pub gc_grace_ms: Option<u64>,
  /// Maximum concurrent subcompaction jobs.
  pub max_job_cnt: Option<usize>,
  /// Target bottommost LSM level.
  pub bottommost_level: Option<u8>,
}

/// Optional `worker.nt` configuration for serverless JS isolate workers.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WorkerDirCfg {
  /// Explicit toggle; defaults to `true` when `worker.nt` is present.
  pub enabled: Option<bool>,
  /// Maximum concurrent worker isolates per core.
  pub max_workers: Option<usize>,
  /// Per-isolate memory ceiling in MiB.
  pub mem_limit_mb: Option<u64>,
  /// Default execution timeout ceiling in milliseconds.
  pub timeout_ms: Option<u64>,
}

/// Optional `cron.nt` configuration for distributed scheduled jobs.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CronDirCfg {
  /// Explicit toggle; defaults to `true` when `cron.nt` is present.
  pub enabled: Option<bool>,
  /// Scheduler tick cadence in milliseconds.
  pub tick_ms: Option<u64>,
  /// Maximum concurrent triggered jobs per scheduler instance.
  pub max_concurrent: Option<usize>,
}

/// Raw parsed contents of a multi-file configuration directory.
#[derive(Debug, Clone, Default)]
pub struct ConfDirCfg {
  /// Resolved directory path.
  pub conf_dir: PathBuf,
  /// Required `node.nt` base node configuration.
  pub node: NodeDirCfg,
  /// Optional `obj.nt`.
  pub obj: Option<ObjDirCfg>,
  /// Optional `pg.nt`.
  pub pg: Option<PgDirCfg>,
  /// Optional `s3.nt`.
  pub s3: Option<S3DirCfg>,
  /// Optional `valkey.nt`.
  pub valkey: Option<ValkeyDirCfg>,
  /// Optional `mariadb.nt`.
  pub mariadb: Option<ProtocolDirCfg>,
  /// Optional `oracle.nt`.
  pub oracle: Option<ProtocolDirCfg>,
  /// Optional `compact.nt`.
  pub compact: Option<CompactDirCfg>,
  /// Optional `worker.nt`.
  pub worker: Option<WorkerDirCfg>,
  /// Optional `cron.nt`.
  pub cron: Option<CronDirCfg>,
  /// Whether `dns.nt` exists in `conf_dir`.
  pub has_dns: bool,
  /// Whether `mail.nt` exists in `conf_dir`.
  pub has_mail: bool,
}

/// Resolved S3 gateway configuration produced from `s3.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ModuleCfg {
  /// Plaintext S3 HTTP listener.
  pub listen: Option<SocketAddr>,
  /// Dedicated HTTPS TLS listener.
  pub tls_listen: Option<SocketAddr>,
  /// Effective TLS configuration (inheriting `node.nt` defaults unless overridden).
  pub tls: ResolvedTlsCfg,
  /// Default region label.
  pub region: Option<String>,
  /// Configured virtual-host domain suffixes.
  pub virtual_host_domain_li: Vec<String>,
  /// Inline object byte threshold.
  pub inline_max_byte: Option<usize>,
  /// Pack volume byte size.
  pub pack_volume_byte: Option<usize>,
  /// Validated storage class entries.
  pub storage_class_li: Vec<S3StorageClassDirCfg>,
}

/// Resolved compaction worker configuration produced from `compact.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactModuleCfg {
  /// Local scratch directory for compaction sorts.
  pub work_dir: Option<PathBuf>,
  /// Poll cadence in milliseconds.
  pub poll_ms: u64,
  /// Lease heartbeat cadence in milliseconds.
  pub heartbeat_ms: u64,
  /// Lease timeout in milliseconds.
  pub lease_timeout_ms: u64,
  /// Orphan SST GC grace window in milliseconds.
  pub gc_grace_ms: u64,
  /// Maximum concurrent jobs.
  pub max_job_cnt: usize,
  /// Bottommost compaction level.
  pub bottommost_level: u8,
}

/// Resolved serverless JS worker configuration produced from `worker.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerModuleCfg {
  /// Maximum concurrent isolates.
  pub max_workers: usize,
  /// Per-isolate memory limit in MiB.
  pub mem_limit_mb: u64,
  /// Default execution timeout in milliseconds.
  pub timeout_ms: u64,
}

/// Resolved distributed cron configuration produced from `cron.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CronModuleCfg {
  /// Tick interval in milliseconds.
  pub tick_ms: u64,
  /// Maximum concurrent jobs.
  pub max_concurrent: usize,
}

/// Additional per-role configurations resolved from a `--conf-dir` directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConfDirServicesCfg {
  /// Node-wide TLS defaults inherited by optional protocol modules.
  pub node_tls: ResolvedTlsCfg,
  /// Effective TLS settings for `pg.nt` when configured.
  pub pg_tls: Option<ResolvedTlsCfg>,
  /// Effective TLS settings for `valkey.nt` when configured.
  pub valkey_tls: Option<ResolvedTlsCfg>,
  /// Effective TLS settings for `mariadb.nt` when configured.
  pub mariadb_tls: Option<ResolvedTlsCfg>,
  /// Effective TLS settings for `oracle.nt` when configured.
  pub oracle_tls: Option<ResolvedTlsCfg>,
  /// Validated object storage pools from `obj.nt`.
  pub pool_li: Vec<PoolCfg>,
  /// Validated S3 gateway module settings from `s3.nt`.
  pub s3: Option<S3ModuleCfg>,
  /// Validated compaction worker module settings from `compact.nt`.
  pub compact: Option<CompactModuleCfg>,
  /// Validated serverless JS worker settings from `worker.nt`.
  pub worker: Option<WorkerModuleCfg>,
  /// Validated cron module settings from `cron.nt`.
  pub cron: Option<CronModuleCfg>,
  /// Consensus seed endpoints from `node.nt`.
  pub seed_li: Vec<String>,
  /// Consensus witness endpoints from `node.nt`.
  pub witness_li: Vec<String>,
  /// Authority lease TTL in milliseconds when specified in `node.nt`.
  pub lease_ttl_ms: Option<u64>,
  /// Consensus heartbeat interval in milliseconds when specified in `node.nt`.
  pub heartbeat_ms: Option<u64>,
  /// Consensus election timeout in milliseconds when specified in `node.nt`.
  pub election_timeout_ms: Option<u64>,
}
