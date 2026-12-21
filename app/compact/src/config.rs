//! Explicit NestedText configuration parser and validator for `anydb-compactd`.

use std::{fs, io::Error as IoError, path::Path};

use serde::Deserialize;
use thiserror::Error;

/// Default configuration path deployed on NixOS compaction nodes.
pub const DEFAULT_CONFIG_PATH: &str = "/etc/anydb/compact.nt";

/// Errors produced when loading or validating `compact.nt`.
#[derive(Debug, Error)]
pub enum ConfigErr {
  /// Reading the config file failed.
  #[error("failed to read config: {0}")]
  Io(#[from] Box<IoError>),
  /// NestedText deserialization failed.
  #[error("invalid nestedtext config: {0}")]
  Parse(Box<str>),
  /// Required field was empty or a numeric interval was zero.
  #[error("invalid config field: {0}")]
  Invalid(&'static str),
}

/// Runtime configuration loaded from `/etc/anydb/compact.nt`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CompactCfg {
  /// Unique worker node identifier (e.g. `n1`).
  pub node_id: String,
  /// EasyTier or internal listen address for metrics/health endpoints.
  pub listen_addr: String,
  /// Internal object storage endpoint reachable over `et0`.
  pub obj_endpoint: String,
  /// Local scratch directory for temporary merge buffers.
  pub work_dir: String,
  /// Poll interval in milliseconds when scanning `.compactions`.
  pub poll_ms: u64,
  /// Heartbeat refresh interval in milliseconds for running leases.
  pub heartbeat_ms: u64,
  /// Lease expiration threshold in milliseconds before coordinator reclaim.
  pub lease_timeout_ms: u64,
  /// Safety grace period in milliseconds before orphan SST/WAL deletion.
  pub gc_grace_ms: u64,
  /// Maximum concurrent compaction jobs executed on this node.
  pub max_job_cnt: usize,
}

/// Parses and validates a NestedText configuration payload.
pub fn parse_config(raw: &str) -> Result<CompactCfg, ConfigErr> {
  let cfg: CompactCfg = serde_nt::from_str(raw).map_err(|e| ConfigErr::Parse(e.to_string().into()))?;
  validate_config(&cfg)?;
  Ok(cfg)
}

/// Reads, parses, and validates a NestedText configuration file from disk.
pub fn load_config(path: &Path) -> Result<CompactCfg, ConfigErr> {
  let raw = fs::read_to_string(path).map_err(|e| ConfigErr::Io(Box::new(e)))?;
  parse_config(&raw)
}

/// Ensures no required string is blank and no interval or concurrency limit is zero.
pub fn validate_config(cfg: &CompactCfg) -> Result<(), ConfigErr> {
  if cfg.node_id.trim().is_empty() {
    return Err(ConfigErr::Invalid("node_id"));
  }
  if cfg.listen_addr.trim().is_empty() {
    return Err(ConfigErr::Invalid("listen_addr"));
  }
  if cfg.obj_endpoint.trim().is_empty() {
    return Err(ConfigErr::Invalid("obj_endpoint"));
  }
  if cfg.work_dir.trim().is_empty() {
    return Err(ConfigErr::Invalid("work_dir"));
  }
  if cfg.poll_ms == 0 {
    return Err(ConfigErr::Invalid("poll_ms"));
  }
  if cfg.heartbeat_ms == 0 {
    return Err(ConfigErr::Invalid("heartbeat_ms"));
  }
  if cfg.lease_timeout_ms <= cfg.heartbeat_ms {
    return Err(ConfigErr::Invalid("lease_timeout_ms"));
  }
  if cfg.gc_grace_ms == 0 {
    return Err(ConfigErr::Invalid("gc_grace_ms"));
  }
  if cfg.max_job_cnt == 0 {
    return Err(ConfigErr::Invalid("max_job_cnt"));
  }
  Ok(())
}
