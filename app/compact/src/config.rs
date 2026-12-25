//! Multi-file `--conf-dir` (`node.nt` + `compact.nt`) configuration loader and validator.

use std::{
  fs, io,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use serde::Deserialize;
use thiserror::Error;

/// Default configuration directory holding `node.nt` and `compact.nt`.
pub const DEFAULT_CONF_DIR: &str = "/etc/anydb";
/// Environment variable overriding [`DEFAULT_CONF_DIR`] when `--conf-dir` is absent.
pub const ENV_CONF_DIR: &str = "ANYDB_CONF_DIR";
/// Default graceful shutdown / drain window in milliseconds.
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 5_000;
/// Default bottommost LSM level where final tombstones can be dropped.
pub const DEFAULT_BOTTOMMOST_LEVEL: u8 = 6;

/// Shared TLS defaults parsed from `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsFileCfg {
  /// TLS mode (`disabled`, `allow`, or `require`).
  pub mode: Option<String>,
  /// Path to server certificate PEM.
  pub cert: Option<String>,
  /// Path to server private key PEM.
  pub key: Option<String>,
}

/// Shared consensus parameters parsed from `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsensusFileCfg {
  /// Peer QUIC addresses tried when connecting to the cluster object/consensus service.
  pub seed_li: Vec<String>,
  /// Optional witness endpoints configured at cluster level.
  pub witness_li: Option<Vec<String>>,
  /// Optional consensus peer list (`node_id@ip:port`).
  pub consensus_peer_li: Option<Vec<String>>,
  /// Optional non-voting learner flag.
  pub learner: Option<bool>,
  /// Optional shard lease TTL in milliseconds.
  pub lease_ttl_ms: Option<u64>,
  /// Optional consensus heartbeat interval in milliseconds.
  pub heartbeat_ms: Option<u64>,
  /// Optional consensus election timeout in milliseconds.
  pub election_timeout_ms: Option<u64>,
  /// Optional initial shard count.
  pub shard_count: Option<u32>,
  /// Optional explicit shard IDs hosted at startup.
  pub init_shard_li: Option<Vec<u64>>,
}

/// Shared auto-increment cache section allowed in `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AutoIdFileCfg {
  /// Maximum cached key entries.
  pub max_entry: Option<usize>,
  /// Minimum allocation step.
  pub min_step: Option<u64>,
  /// Maximum 64-bit allocation step.
  pub max_step: Option<u64>,
  /// Maximum 32-bit allocation step.
  pub max_step_i32: Option<u64>,
  /// Cache entry TTL in milliseconds.
  pub ttl_ms: Option<u64>,
}

/// Shared usage metering section allowed in `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsageFileCfg {
  /// Flush interval in milliseconds.
  pub flush_interval_ms: Option<u64>,
  /// Hourly roll-up retention in days.
  pub hourly_retention_day: Option<u32>,
  /// Daily roll-up retention in months.
  pub daily_retention_month: Option<u32>,
}

/// Shared storage runtime section allowed in `node.nt`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageFileCfg {
  /// Local storage directory path.
  pub data_dir: Option<String>,
  /// Comma-separated cluster peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Whether read-committed retries check latest timestamps.
  pub enable_rc_check_ts: Option<bool>,
  /// External QoS resource group.
  pub resource_group_external: Option<String>,
  /// Internal QoS resource group.
  pub resource_group_internal: Option<String>,
  /// First retry backoff in milliseconds.
  pub backoff_base_ms: Option<u64>,
  /// Maximum retry backoff in milliseconds.
  pub backoff_max_ms: Option<u64>,
  /// Maximum retry attempts.
  pub backoff_max_attempt: Option<u32>,
}

/// Raw `node.nt` configuration shared by all `anydb` node daemons.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeFileCfg {
  /// Globally unique node identifier reused as worker identity prefix.
  pub node_id: String,
  /// Internal plaintext QUIC peer listen address.
  pub peer_listen: String,
  /// Shared consensus section carrying cluster peer seeds.
  pub consensus: ConsensusFileCfg,
  /// Worker core count (defaults to `1` for `anydb-compactd`).
  pub worker_core_cnt: Option<usize>,
  /// Optional CPU core pinning list.
  pub pin_cpu_li: Option<Vec<usize>>,
  /// Optional node local data directory.
  pub data_dir: Option<String>,
  /// Optional logical keyspace prefix.
  pub keyspace_prefix: Option<String>,
  /// Optional auto-create keyspace flag.
  pub auto_create_keyspace: Option<bool>,
  /// Optional comma-separated peer endpoints.
  pub peer_endpoint_li: Option<String>,
  /// Optional admin HTTP listen address.
  pub admin_listen: Option<String>,
  /// Optional local admin Unix domain socket path.
  pub admin_uds: Option<String>,
  /// Optional node private key path.
  pub node_key: Option<String>,
  /// Optional Unix socket directory.
  pub uds_dir: Option<String>,
  /// Optional default TLS section.
  pub tls: Option<TlsFileCfg>,
  /// Optional top-level TLS mode alias.
  pub tls_mode: Option<String>,
  /// Optional top-level TLS certificate alias.
  pub tls_cert: Option<String>,
  /// Optional top-level TLS private key alias.
  pub tls_key: Option<String>,
  /// Optional storage runtime section.
  pub storage: Option<StorageFileCfg>,
  /// Optional auto-increment cache section.
  pub autoid: Option<AutoIdFileCfg>,
  /// Optional usage metering section.
  pub usage: Option<UsageFileCfg>,
  /// Optional graceful shutdown drain timeout in milliseconds.
  pub shutdown_grace_ms: Option<u64>,
  /// Optional KV role override flag.
  pub kv_enabled: Option<bool>,
  /// Optional consensus role override flag.
  pub consensus_enabled: Option<bool>,
  /// Optional peer KV endpoints.
  pub kv_peer_li: Option<Vec<String>>,
  /// Optional peer object-store endpoints.
  pub obj_peer_li: Option<Vec<String>>,
}

/// Raw `compact.nt` configuration dedicated to compaction worker tuning.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompactFileCfg {
  /// Whether compaction worker execution is enabled (defaults to `true`).
  pub enabled: Option<bool>,
  /// Local scratch / staging work directory for compaction operations.
  pub work_dir: String,
  /// Idle poll cadence in milliseconds when no jobs are pending.
  pub poll_ms: u64,
  /// Lease heartbeat interval in milliseconds during active jobs.
  pub heartbeat_ms: u64,
  /// Claimed lease expiration duration in milliseconds.
  pub lease_timeout_ms: u64,
  /// Safe garbage collection grace window in milliseconds.
  pub gc_grace_ms: u64,
  /// Maximum number of concurrent compaction jobs executed on this core.
  pub max_job_cnt: usize,
  /// Optional bottommost LSM level where final tombstones may be dropped.
  pub bottommost_level: Option<u8>,
}

/// Fully validated runtime configuration merged from `node.nt` and `compact.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactCfg {
  /// Directory from which `node.nt` and `compact.nt` were loaded.
  pub conf_dir: PathBuf,
  /// Node identifier used as compaction worker identity.
  pub node_id: String,
  /// Internal QUIC peer address configured in `node.nt`.
  pub peer_listen: SocketAddr,
  /// Validated cluster object/consensus seed addresses from `node.nt`.
  pub seed_li: Vec<SocketAddr>,
  /// Whether `compact.nt` enabled this daemon role.
  pub enabled: bool,
  /// Local scratch directory for compaction runtime bookkeeping.
  pub work_dir: PathBuf,
  /// Idle poll cadence in milliseconds.
  pub poll_ms: u64,
  /// Lease heartbeat cadence in milliseconds.
  pub heartbeat_ms: u64,
  /// Lease expiration timeout in milliseconds.
  pub lease_timeout_ms: u64,
  /// Safe GC grace window in milliseconds.
  pub gc_grace_ms: u64,
  /// Maximum concurrent jobs claimed and executed on this runtime.
  pub max_job_cnt: usize,
  /// Bottommost LSM level for tombstone dropping.
  pub bottommost_level: u8,
  /// Graceful drain window in milliseconds on shutdown or reload.
  pub shutdown_grace_ms: u64,
  /// Configured worker core count (`>= 1`).
  pub worker_core_cnt: usize,
  /// Optional pinned CPU IDs.
  pub pin_cpu_li: Vec<usize>,
}

/// Errors returned while resolving, parsing, or validating `--conf-dir`.
#[derive(Debug, Error)]
pub enum ConfigErr {
  /// Filesystem I/O failure reading configuration files.
  #[error("failed to read {path}: {source}")]
  Io {
    /// Target file path.
    path: PathBuf,
    /// Underlying I/O error.
    source: io::Error,
  },
  /// Required `node.nt` base file does not exist in `--conf-dir`.
  #[error("missing required node configuration file: {0}")]
  MissingNodeCfg(PathBuf),
  /// Required `compact.nt` module file does not exist in `--conf-dir`.
  #[error("missing compact configuration file: {0}")]
  MissingCompactCfg(PathBuf),
  /// NestedText deserialization failure (including unknown keys under `deny_unknown_fields`).
  #[error("invalid {file} NestedText syntax: {source}")]
  Parse {
    /// File name (`node.nt` or `compact.nt`).
    file: &'static str,
    /// Parser error.
    source: serde_nt::Error,
  },
  /// Semantic validation failure on parsed values or socket addresses.
  #[error("invalid compact configuration: {0}")]
  Invalid(&'static str),
}

/// Resolves `--conf-dir` using precedence `CLI > ANYDB_CONF_DIR > /etc/anydb`.
pub fn resolve_conf_dir(cli_conf_dir: Option<&Path>, env_conf_dir: Option<&str>) -> PathBuf {
  if let Some(dir) = cli_conf_dir {
    return dir.to_path_buf();
  }
  if let Some(env_val) = env_conf_dir {
    let trimmed = env_val.trim();
    if !trimmed.is_empty() {
      return PathBuf::from(trimmed);
    }
  }
  PathBuf::from(DEFAULT_CONF_DIR)
}

/// Parses and validates `node.nt` + `compact.nt` content strings for `conf_dir`.
pub fn parse_conf_pair(
  conf_dir: &Path,
  node_raw: &str,
  compact_raw: &str,
) -> Result<CompactCfg, ConfigErr> {
  let node: NodeFileCfg = serde_nt::from_str(node_raw).map_err(|source| ConfigErr::Parse {
    file: "node.nt",
    source,
  })?;
  let compact: CompactFileCfg =
    serde_nt::from_str(compact_raw).map_err(|source| ConfigErr::Parse {
      file: "compact.nt",
      source,
    })?;

  let peer_listen: SocketAddr = node
    .peer_listen
    .trim()
    .parse()
    .map_err(|_| ConfigErr::Invalid("node.nt peer_listen must be a valid host:port"))?;

  let mut seed_li = Vec::with_capacity(node.consensus.seed_li.len());
  for raw_seed in &node.consensus.seed_li {
    let addr: SocketAddr = raw_seed
      .trim()
      .parse()
      .map_err(|_| ConfigErr::Invalid("node.nt consensus.seed_li contains invalid host:port"))?;
    seed_li.push(addr);
  }

  let cfg = CompactCfg {
    conf_dir: conf_dir.to_path_buf(),
    node_id: node.node_id.trim().to_string(),
    peer_listen,
    seed_li,
    enabled: compact.enabled.unwrap_or(true),
    work_dir: PathBuf::from(compact.work_dir.trim()),
    poll_ms: compact.poll_ms,
    heartbeat_ms: compact.heartbeat_ms,
    lease_timeout_ms: compact.lease_timeout_ms,
    gc_grace_ms: compact.gc_grace_ms,
    max_job_cnt: compact.max_job_cnt,
    bottommost_level: compact.bottommost_level.unwrap_or(DEFAULT_BOTTOMMOST_LEVEL),
    shutdown_grace_ms: node.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS),
    worker_core_cnt: node.worker_core_cnt.unwrap_or(1),
    pin_cpu_li: node.pin_cpu_li.unwrap_or_default(),
  };
  validate_config(&cfg)?;
  Ok(cfg)
}

/// Validates semantic invariants on a resolved [`CompactCfg`].
pub fn validate_config(cfg: &CompactCfg) -> Result<(), ConfigErr> {
  if cfg.node_id.trim().is_empty() {
    return Err(ConfigErr::Invalid("node.nt node_id must not be empty"));
  }
  if cfg.seed_li.is_empty() {
    return Err(ConfigErr::Invalid(
      "node.nt consensus.seed_li must contain at least one seed",
    ));
  }
  if cfg.work_dir.as_os_str().is_empty() {
    return Err(ConfigErr::Invalid("compact.nt work_dir must not be empty"));
  }
  if cfg.poll_ms == 0 {
    return Err(ConfigErr::Invalid("compact.nt poll_ms must be > 0"));
  }
  if cfg.heartbeat_ms == 0 {
    return Err(ConfigErr::Invalid("compact.nt heartbeat_ms must be > 0"));
  }
  if cfg.lease_timeout_ms <= cfg.heartbeat_ms {
    return Err(ConfigErr::Invalid(
      "compact.nt lease_timeout_ms must be > heartbeat_ms",
    ));
  }
  if cfg.max_job_cnt == 0 {
    return Err(ConfigErr::Invalid("compact.nt max_job_cnt must be > 0"));
  }
  if cfg.worker_core_cnt == 0 {
    return Err(ConfigErr::Invalid("node.nt worker_core_cnt must be > 0"));
  }
  if cfg.shutdown_grace_ms == 0 {
    return Err(ConfigErr::Invalid("node.nt shutdown_grace_ms must be > 0"));
  }
  Ok(())
}

/// Loads and validates `node.nt` and `compact.nt` from `conf_dir`.
pub fn load_conf_dir(conf_dir: &Path) -> Result<CompactCfg, ConfigErr> {
  let node_path = conf_dir.join("node.nt");
  if !node_path.exists() {
    return Err(ConfigErr::MissingNodeCfg(node_path));
  }
  let compact_path = conf_dir.join("compact.nt");
  if !compact_path.exists() {
    return Err(ConfigErr::MissingCompactCfg(compact_path));
  }
  let node_raw = fs::read_to_string(&node_path).map_err(|source| ConfigErr::Io {
    path: node_path,
    source,
  })?;
  let compact_raw = fs::read_to_string(&compact_path).map_err(|source| ConfigErr::Io {
    path: compact_path,
    source,
  })?;
  parse_conf_pair(conf_dir, &node_raw, &compact_raw)
}
