//! Pure-value engine configuration shared across runtime and protocol engines.

use core::time::Duration;
use std::path::PathBuf;

/// Default shared keyspace prefix.
pub const DEFAULT_KEYSPACE: &str = "anydb";
/// One worker's operator memory budget: 64 MiB.
pub const DEFAULT_WORK_MEM: usize = 64 * 1024 * 1024;
/// Rows requested by the first scan paging batch.
pub const DEFAULT_PAGING_MIN: usize = 64;
/// Rows requested once the paging ramp reaches its ceiling.
pub const DEFAULT_PAGING_MAX: usize = 1024;
/// Default interval between two usage flushes.
pub const DEFAULT_USAGE_FLUSH_MS: u64 = 120_000;
/// Hourly usage buckets kept online.
pub const DEFAULT_USAGE_HOURLY_RETENTION_DAY: u32 = 90;
/// Default bcrypt cost ceiling of `pgcrypto`.
pub const DEFAULT_PGCRYPTO_MAX_BF_ROUND: u32 = 12;
/// Default rounds ceiling of the `pgcrypto` SHA and DES crypt families.
pub const DEFAULT_PGCRYPTO_MAX_SHA_ROUND: u32 = 500_000;
/// Default OpenPGP S2K iteration byte ceiling of `pgcrypto` (4 MiB).
pub const DEFAULT_PGCRYPTO_MAX_S2K_ITER: u32 = 4 * 1024 * 1024;
/// Lowest bcrypt cost accepted by `pgcrypto`.
pub const MIN_PGCRYPTO_MAX_BF_ROUND: u32 = 4;
/// Lowest SHA-crypt rounds accepted by `pgcrypto`.
pub const MIN_PGCRYPTO_MAX_SHA_ROUND: u32 = 1_000;
/// Lowest OpenPGP `s2k-count` accepted by `pgcrypto`.
pub const MIN_PGCRYPTO_MAX_S2K_ITER: u32 = 1_024;
/// Largest bcrypt cost PostgreSQL accepts.
pub const MAX_PGCRYPTO_MAX_BF_ROUND: u32 = 31;
/// Largest SHA-crypt rounds PostgreSQL accepts.
pub const MAX_PGCRYPTO_MAX_SHA_ROUND: u32 = 999_999_999;
/// Largest OpenPGP `s2k-count` PostgreSQL accepts.
pub const MAX_PGCRYPTO_MAX_S2K_ITER: u32 = 65_011_712;

/// Node-level compute budget of the `pgcrypto` extension.
///
/// The budget is configured by the operator and cannot be changed by a tenant
/// session, so one tenant cannot raise the derivation cost another tenant
/// shares the node with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCryptoCfg {
  /// Highest bcrypt cost accepted by `crypt` and `gen_salt`.
  pub max_bf_round: u32,
  /// Highest rounds accepted by the SHA and DES crypt families.
  pub max_sha_round: u32,
  /// Highest OpenPGP S2K iteration byte count accepted on derivation.
  pub max_s2k_iter: u32,
}

impl Default for PgCryptoCfg {
  #[inline]
  fn default() -> Self {
    Self {
      max_bf_round: DEFAULT_PGCRYPTO_MAX_BF_ROUND,
      max_sha_round: DEFAULT_PGCRYPTO_MAX_SHA_ROUND,
      max_s2k_iter: DEFAULT_PGCRYPTO_MAX_S2K_ITER,
    }
  }
}

impl PgCryptoCfg {
  /// Builds a validated budget from explicit ceilings.
  #[must_use]
  pub const fn new(max_bf_round: u32, max_sha_round: u32, max_s2k_iter: u32) -> Self {
    Self {
      max_bf_round,
      max_sha_round,
      max_s2k_iter,
    }
  }

  /// Validates every ceiling inside the PostgreSQL accepted range.
  ///
  /// # Errors
  ///
  /// Returns a static diagnostic string when a ceiling is out of range.
  #[inline]
  pub fn validate(&self) -> Result<(), &'static str> {
    if !(MIN_PGCRYPTO_MAX_BF_ROUND..=MAX_PGCRYPTO_MAX_BF_ROUND).contains(&self.max_bf_round) {
      return Err("pgcrypto max_bf_round must be between 4 and 31");
    }
    if !(MIN_PGCRYPTO_MAX_SHA_ROUND..=MAX_PGCRYPTO_MAX_SHA_ROUND).contains(&self.max_sha_round) {
      return Err("pgcrypto max_sha_round must be between 1000 and 999999999");
    }
    if !(MIN_PGCRYPTO_MAX_S2K_ITER..=MAX_PGCRYPTO_MAX_S2K_ITER).contains(&self.max_s2k_iter) {
      return Err("pgcrypto max_s2k_iter must be between 1024 and 65011712");
    }
    Ok(())
  }
}

/// Node-level configuration of built-in plugins.
///
/// Sessions receive this configuration read-only through the plugin host, so a
/// tenant can never raise a node resource ceiling through a session setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NodePluginCfg {
  /// Compute budget of the `pgcrypto` extension.
  pub pgcrypto: PgCryptoCfg,
}

impl NodePluginCfg {
  /// Validates every plugin section.
  ///
  /// # Errors
  ///
  /// Returns a static diagnostic string for the first invalid value.
  #[inline]
  pub fn validate(&self) -> Result<(), &'static str> {
    self.pgcrypto.validate()
  }
}

/// Retry and reconnect backoff policy shared by runtime loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryCfg {
  /// Initial delay before the first retry.
  pub base_delay: Duration,
  /// Maximum delay ceiling between attempts.
  pub max_delay: Duration,
  /// Maximum retry count before surfacing the error.
  pub max_attempt: u32,
  /// Uniform jitter percentage applied to each delay (`0..=100`).
  pub jitter_pct: u8,
}

impl Default for RetryCfg {
  #[inline]
  fn default() -> Self {
    Self {
      base_delay: Duration::from_millis(2),
      max_delay: Duration::from_millis(100),
      max_attempt: 8,
      jitter_pct: 25,
    }
  }
}

impl RetryCfg {
  /// Validates the retry backoff window invariants.
  ///
  /// # Errors
  ///
  /// Returns an error string when `base_delay` exceeds `max_delay`.
  #[inline]
  pub fn validate(&self) -> Result<(), &'static str> {
    if self.base_delay > self.max_delay {
      return Err("backoff_cfg.base_delay must not exceed backoff_cfg.max_delay");
    }
    Ok(())
  }
}

/// Validates the common scalar invariants shared by all engine configurations.
///
/// # Errors
///
/// Returns a static diagnostic string for the first violated invariant.
pub fn validate_shared_invariants(
  worker_core_cnt: usize,
  work_mem: usize,
  paging_min: usize,
  paging_max: usize,
  keyspace: &str,
  backoff_cfg: &RetryCfg,
) -> Result<(), &'static str> {
  if worker_core_cnt == 0 {
    return Err("worker_core_cnt must be at least one");
  }
  if work_mem == 0 {
    return Err("work_mem must be positive");
  }
  if paging_min > paging_max {
    return Err("paging_min must not exceed paging_max");
  }
  if keyspace.is_empty() {
    return Err("keyspace must not be empty");
  }
  backoff_cfg.validate()
}

/// Pure-value configuration fields shared across protocol-neutral and protocol
/// engine configurations without introducing crate-level dependencies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedEngineCfg {
  /// Local data directory for embedded storage state, if persistent.
  pub data_dir: Option<PathBuf>,
  /// Cluster peer node endpoints for multi-node assembly.
  pub peer_endpoint_li: Vec<String>,
  /// Keyspace name prefix (`<prefix>_sys` and `<prefix>_<engine>`).
  pub keyspace: String,
  /// Globally unique compute-node identifier, or `None` to derive one at boot.
  pub node_id: Option<u32>,
  /// SQL worker core count; the instance also pins one Infra core.
  pub worker_core_cnt: usize,
  /// Explicit CPU ids; empty selects performance cores first.
  pub pin_cpu_li: Vec<u16>,
  /// Per-operator memory budget in bytes.
  pub work_mem: usize,
  /// First scan paging batch size.
  pub paging_min: usize,
  /// Maximum scan paging batch size.
  pub paging_max: usize,
  /// Whether read-committed retries perform a fresh latest timestamp check.
  pub enable_rc_check_ts: bool,
  /// Retry and reconnect backoff policy.
  pub backoff_cfg: RetryCfg,
  /// Server certificate path.
  pub tls_cert: Option<PathBuf>,
  /// Server private key path.
  pub tls_key: Option<PathBuf>,
  /// Milliseconds between usage flushes.
  pub usage_flush_interval_ms: u64,
  /// Hourly usage retention in days.
  pub usage_hourly_retention_day: u32,
  /// Node-level configuration of built-in plugins.
  pub plugin: NodePluginCfg,
}

impl Default for SharedEngineCfg {
  #[inline]
  fn default() -> Self {
    Self {
      data_dir: None,
      peer_endpoint_li: Vec::new(),
      keyspace: DEFAULT_KEYSPACE.to_owned(),
      node_id: None,
      worker_core_cnt: 1,
      pin_cpu_li: Vec::new(),
      work_mem: DEFAULT_WORK_MEM,
      paging_min: DEFAULT_PAGING_MIN,
      paging_max: DEFAULT_PAGING_MAX,
      enable_rc_check_ts: true,
      backoff_cfg: RetryCfg::default(),
      tls_cert: None,
      tls_key: None,
      usage_flush_interval_ms: DEFAULT_USAGE_FLUSH_MS,
      usage_hourly_retention_day: DEFAULT_USAGE_HOURLY_RETENTION_DAY,
      plugin: NodePluginCfg::default(),
    }
  }
}

impl SharedEngineCfg {
  /// Validates invariants over the shared pure-value fields.
  ///
  /// # Errors
  ///
  /// Returns a static diagnostic string for the first violated invariant.
  pub fn validate(&self) -> Result<(), &'static str> {
    validate_shared_invariants(
      self.worker_core_cnt,
      self.work_mem,
      self.paging_min,
      self.paging_max,
      &self.keyspace,
      &self.backoff_cfg,
    )?;
    self.plugin.validate()
  }
}
