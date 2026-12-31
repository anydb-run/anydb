//! Multi-file `--conf-dir` (`node.nt` + `compact.nt`) configuration loader and validator.

use std::{
  fs, io,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb_runtime_meta::{
  CompactDirCfg, ConfDirSnapshot, Error as RuntimeMetaError, NodeDirCfg, PeerEndpointErr,
  PeerMtlsErr, ReloadPolicyErr, compact_staging_dir, parse_pin_cpu_li, parse_sock,
};
pub use anydb_runtime_meta::{
  DEFAULT_COMPACT_BOTTOMMOST_LEVEL as DEFAULT_BOTTOMMOST_LEVEL, DEFAULT_COMPACT_GC_GRACE_MS,
  DEFAULT_COMPACT_HEARTBEAT_MS, DEFAULT_COMPACT_LEASE_TIMEOUT_MS, DEFAULT_COMPACT_MAX_JOB_CNT,
  DEFAULT_COMPACT_POLL_MS, DEFAULT_CONF_DIR, ENV_CONF_DIR, ResolvedPeerMtlsCfg,
};
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::NetClass;
use anydb_spi_type::NodeEndpointSet;
use thiserror::Error;

/// Default graceful shutdown / drain window in milliseconds.
pub const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 5_000;

/// Fully validated runtime configuration merged from `node.nt` and `compact.nt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactCfg {
  /// Directory from which `node.nt` and `compact.nt` were loaded.
  pub conf_dir: PathBuf,
  /// Node identifier used as compaction worker identity.
  pub node_id: String,
  /// Internal QUIC peer address configured in `node.nt`.
  pub peer_listen: SocketAddr,
  /// Every validated inter-node listener address, primary first (`peer_listen` then `peer_listen_li`).
  pub peer_listen_li: Vec<SocketAddr>,
  /// Advertised multi-plane endpoint set when `node.nt` declared one.
  pub advertise_endpoint_li: Option<NodeEndpointSet>,
  /// Optional inter-node peer mTLS credential triplet resolved from `node.nt` `tls`.
  pub peer_mtls: Option<ResolvedPeerMtlsCfg>,
  /// Validated cluster object/consensus seed addresses from `node.nt`.
  pub seed_li: Vec<SocketAddr>,
  /// Explicit remote object peer addresses from `node.nt` when configured.
  pub obj_peer_li: Vec<SocketAddr>,
  /// Whether `compact.nt` enabled this daemon role.
  pub enabled: bool,
  /// Mandatory local directory for SST staging spill files.
  ///
  /// Resolved from `compact.nt work_dir`, or the fixed `compact-staging` subdirectory of
  /// the node data directory when `work_dir` is omitted.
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
  pub pin_cpu_li: Vec<u16>,
  /// Raw parsed `node.nt` + `compact.nt` snapshot used for SIGHUP reload policy checks.
  snapshot: ConfDirSnapshot,
}

impl CompactCfg {
  /// Validates that `next` modifies only whitelisted hot-reloadable tuning fields.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigErr::ReloadPolicy`] if any immutable structural field changed.
  pub fn validate_reload(&self, next: &Self) -> Result<(), ConfigErr> {
    self
      .snapshot
      .validate_reload(&next.snapshot)
      .map_err(ConfigErr::ReloadPolicy)
  }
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
  /// SIGHUP reload rejected due to immutable structural field modification.
  #[error(transparent)]
  ReloadPolicy(#[from] ReloadPolicyErr),
}

/// Resolves `--conf-dir` using precedence `CLI > ANYDB_CONF_DIR > /etc/anydb`.
#[must_use]
pub fn resolve_conf_dir(cli_conf_dir: Option<&Path>, env_conf_dir: Option<&str>) -> PathBuf {
  anydb_runtime_meta::resolve_conf_dir(cli_conf_dir, env_conf_dir)
}

/// Maps shared peer endpoint validation failures to stable static configuration diagnostics.
fn map_peer_endpoint_err(err: RuntimeMetaError) -> ConfigErr {
  match err {
    RuntimeMetaError::PeerEndpoint(inner) => match *inner {
      PeerEndpointErr::PeerListenLiEmpty => {
        ConfigErr::Invalid("node.nt peer_listen_li must not be empty")
      }
      PeerEndpointErr::PeerListenLiDuplicate => {
        ConfigErr::Invalid("node.nt peer_listen_li contains duplicate addr")
      }
      PeerEndpointErr::AdvertiseEndpointLiEmpty => {
        ConfigErr::Invalid("node.nt advertise_endpoint_li must not be empty")
      }
      PeerEndpointErr::EndpointPlanesEmpty | PeerEndpointErr::UnknownPlane(_) => {
        ConfigErr::Invalid("node.nt endpoint planes or plane label is invalid")
      }
      PeerEndpointErr::UnknownNetClass(_) => {
        ConfigErr::Invalid("node.nt endpoint net_class must be private or public")
      }
      PeerEndpointErr::InvalidSocketAddr(_) => {
        ConfigErr::Invalid("node.nt contains an invalid host:port socket address")
      }
      PeerEndpointErr::InvalidEndpoint { .. } | PeerEndpointErr::InvalidEndpointSet(_) => {
        ConfigErr::Invalid("node.nt peer listener or endpoint configuration is invalid")
      }
    },
    _ => ConfigErr::Invalid("node.nt peer listener or endpoint configuration is invalid"),
  }
}

/// Maps shared peer mTLS credential validation failures to static configuration errors.
fn map_peer_mtls_err(err: RuntimeMetaError) -> ConfigErr {
  match err {
    RuntimeMetaError::PeerMtls(inner) => match *inner {
      PeerMtlsErr::EmptyField { .. } => {
        ConfigErr::Invalid("node.nt tls peer_ca_cert, peer_cert, and peer_key must not be empty")
      }
      PeerMtlsErr::IncompleteTriplet { .. } | PeerMtlsErr::MissingTriplet { .. } => {
        ConfigErr::Invalid(
          "node.nt tls peer mTLS requires all three of peer_ca_cert, peer_cert, and peer_key",
        )
      }
      PeerMtlsErr::PublicEndpointsRequireMtls => ConfigErr::Invalid(
        "node.nt with public endpoints requires tls peer_ca_cert, peer_cert, and peer_key",
      ),
    },
    other => map_peer_endpoint_err(other),
  }
}

/// Parses and validates `node.nt` + `compact.nt` content strings for `conf_dir`.
///
/// # Errors
///
/// Returns [`ConfigErr::Parse`] on NestedText or unknown-field errors, or
/// [`ConfigErr::Invalid`] when semantic invariants fail.
pub fn parse_conf_pair(
  conf_dir: &Path,
  node_raw: &str,
  compact_raw: &str,
) -> Result<CompactCfg, ConfigErr> {
  let node: NodeDirCfg = serde_nt::from_str(node_raw).map_err(|source| ConfigErr::Parse {
    file: "node.nt",
    source,
  })?;
  let compact: CompactDirCfg = serde_nt::from_str::<Option<CompactDirCfg>>(compact_raw)
    .map(Option::unwrap_or_default)
    .map_err(|source| ConfigErr::Parse {
      file: "compact.nt",
      source,
    })?;

  if node.consensus.as_ref().and_then(|c| c.cluster_id) == Some(0) {
    return Err(ConfigErr::Invalid(
      "node.nt consensus.cluster_id must be greater than zero",
    ));
  }

  let enabled = compact.enabled.unwrap_or(true);
  let (_, peer_listen_li, advertise_endpoint_li) = node
    .resolve_peer_endpoints()
    .map_err(map_peer_endpoint_err)?;
  let peer_mtls = node.resolve_peer_mtls(false).map_err(map_peer_mtls_err)?;
  let peer_listen = match peer_listen_li.first().copied() {
    Some(addr) => addr,
    None if !enabled => SocketAddr::from(([127, 0, 0, 1], 0)),
    None => {
      return Err(ConfigErr::Invalid(
        "node.nt must declare peer_listen or peer_listen_li",
      ));
    }
  };

  let raw_seeds = node
    .consensus
    .as_ref()
    .and_then(|c| c.seed_li.as_deref())
    .unwrap_or(&[]);
  let mut seed_li = Vec::with_capacity(raw_seeds.len());
  for raw_seed in raw_seeds {
    let addr = parse_sock(raw_seed)
      .map_err(|_| ConfigErr::Invalid("node.nt consensus.seed_li contains invalid host:port"))?;
    seed_li.push(addr);
  }

  let obj_peer_li = match node.obj_peer_li.as_deref() {
    Some([]) => {
      return Err(ConfigErr::Invalid("node.nt obj_peer_li must not be empty"));
    }
    Some(raw_li) => raw_li
      .iter()
      .map(|raw| {
        parse_sock(raw)
          .map_err(|_| ConfigErr::Invalid("node.nt obj_peer_li contains invalid host:port"))
      })
      .collect::<Result<Vec<_>, _>>()?,
    None => Vec::new(),
  };

  let pin_cpu_li = node
    .pin_cpu_li
    .as_deref()
    .map(parse_pin_cpu_li)
    .transpose()
    .map_err(|_| ConfigErr::Invalid("node.nt pin_cpu_li contains invalid CPU id"))?
    .unwrap_or_default();

  let node_id = node
    .node_id
    .as_deref()
    .map(str::trim)
    .unwrap_or_default()
    .to_owned();
  let work_dir = resolve_work_dir(&node, compact.work_dir.as_deref())?;
  let poll_ms = compact.poll_ms.unwrap_or(DEFAULT_COMPACT_POLL_MS);
  let heartbeat_ms = compact.heartbeat_ms.unwrap_or(DEFAULT_COMPACT_HEARTBEAT_MS);
  let lease_timeout_ms = compact
    .lease_timeout_ms
    .unwrap_or(DEFAULT_COMPACT_LEASE_TIMEOUT_MS);
  let gc_grace_ms = compact.gc_grace_ms.unwrap_or(DEFAULT_COMPACT_GC_GRACE_MS);
  let max_job_cnt = compact.max_job_cnt.unwrap_or(DEFAULT_COMPACT_MAX_JOB_CNT);
  let bottommost_level = compact.bottommost_level.unwrap_or(DEFAULT_BOTTOMMOST_LEVEL);
  let shutdown_grace_ms = node.shutdown_grace_ms.unwrap_or(DEFAULT_SHUTDOWN_GRACE_MS);
  let worker_core_cnt = node.worker_core_cnt.unwrap_or(1);

  let snapshot = ConfDirSnapshot::from_node_compact(node, compact);

  let cfg = CompactCfg {
    conf_dir: conf_dir.to_path_buf(),
    node_id,
    peer_listen,
    peer_listen_li,
    advertise_endpoint_li,
    peer_mtls,
    seed_li,
    obj_peer_li,
    enabled,
    work_dir,
    poll_ms,
    heartbeat_ms,
    lease_timeout_ms,
    gc_grace_ms,
    max_job_cnt,
    bottommost_level,
    shutdown_grace_ms,
    worker_core_cnt,
    pin_cpu_li,
    snapshot,
  };
  validate_config(&cfg)?;
  Ok(cfg)
}

/// Resolves the mandatory SST staging directory for `node` and `compact.nt work_dir`.
///
/// An explicit `work_dir` wins, otherwise the node data directory hosts the
/// `compact-staging` subdirectory. Compaction without either is a startup error rather
/// than a spill into the process working directory.
fn resolve_work_dir(node: &NodeDirCfg, work_dir: Option<&str>) -> Result<PathBuf, ConfigErr> {
  let data_dir = node
    .data_dir
    .as_deref()
    .or_else(|| node.storage.as_ref().and_then(|s| s.data_dir.as_deref()));
  compact_staging_dir(work_dir.map(Path::new), data_dir.map(Path::new)).ok_or(ConfigErr::Invalid(
    "compact.nt work_dir or node.nt data_dir must configure the compaction staging directory",
  ))
}

/// Validates semantic invariants on a resolved [`CompactCfg`].
///
/// # Errors
///
/// Returns [`ConfigErr::Invalid`] if node identity, worker counts, or enabled compaction
/// timing and peer invariants are violated.
pub fn validate_config(cfg: &CompactCfg) -> Result<(), ConfigErr> {
  if cfg.node_id.trim().is_empty() {
    return Err(ConfigErr::Invalid("node.nt node_id must not be empty"));
  }
  #[cfg(not(feature = "quic-mtls"))]
  if cfg.peer_mtls.is_some() {
    return Err(ConfigErr::Invalid(
      "node.nt tls peer mTLS configuration requires the `quic-mtls` feature",
    ));
  }
  if let Some(set) = &cfg.advertise_endpoint_li
    && set.validate().is_err()
  {
    return Err(ConfigErr::Invalid(
      "node.nt advertise_endpoint_li is invalid",
    ));
  }
  #[cfg(not(feature = "quic-mtls"))]
  if cfg
    .advertise_endpoint_li
    .as_ref()
    .is_some_and(|set| set.iter().any(|ep| ep.net_class == NetClass::Public))
  {
    return Err(ConfigErr::Invalid(
      "NetClass::Public peer endpoints require the `quic-mtls` feature",
    ));
  }
  if cfg.work_dir.to_string_lossy().trim().is_empty() {
    return Err(ConfigErr::Invalid("compact.nt work_dir must not be empty"));
  }
  if cfg.worker_core_cnt == 0 {
    return Err(ConfigErr::Invalid("node.nt worker_core_cnt must be > 0"));
  }
  if cfg.shutdown_grace_ms == 0 {
    return Err(ConfigErr::Invalid("node.nt shutdown_grace_ms must be > 0"));
  }
  if cfg.enabled {
    if cfg.peer_listen_li.is_empty() {
      return Err(ConfigErr::Invalid(
        "node.nt must declare peer_listen or peer_listen_li",
      ));
    }
    if cfg.seed_li.is_empty() && cfg.obj_peer_li.is_empty() {
      return Err(ConfigErr::Invalid(
        "node.nt consensus.seed_li or obj_peer_li must contain at least one endpoint",
      ));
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
    if cfg.bottommost_level == 0 {
      return Err(ConfigErr::Invalid(
        "compact.nt bottommost_level must be > 0",
      ));
    }
  }
  Ok(())
}

/// Loads and validates `node.nt` and `compact.nt` from `conf_dir`.
///
/// # Errors
///
/// Returns [`ConfigErr::MissingNodeCfg`], [`ConfigErr::MissingCompactCfg`],
/// [`ConfigErr::Io`], [`ConfigErr::Parse`], or [`ConfigErr::Invalid`].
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
