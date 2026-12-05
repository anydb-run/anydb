//! Embedded engine configuration.
//!
//! Every knob is a plain value: the instance copies what it needs when a core
//! is assembled, so a caller can keep or mutate its configuration afterwards.

use core::time::Duration;
use std::{net::SocketAddr, path::PathBuf};

use anydb_autoid::AutoIdCfg;
use anydb_base::{KeyspaceId, TimeoutCeiling};
use anydb_net::TlsMode;

use crate::error::{Error, Result};

/// Keyspace created by default, matching `core/base/src/scope.rs`.
pub const DEFAULT_KEYSPACE: &str = "anydb";
/// One worker's operator memory budget: 64 MiB.
pub const DEFAULT_WORK_MEM: usize = 64 * 1024 * 1024;
/// Rows requested by the first coprocessor paging response.
pub const DEFAULT_PAGING_MIN: usize = 64;
/// Rows requested once the paging ramp reaches its ceiling.
pub const DEFAULT_PAGING_MAX: usize = 1024;
/// Default interval between two usage flushes.
pub const DEFAULT_USAGE_FLUSH_MS: u64 = 1_000;
/// Hourly usage buckets kept online.
pub const DEFAULT_USAGE_HOURLY_RETENTION_DAY: u32 = 90;
/// Daily usage buckets kept online.
pub const DEFAULT_USAGE_DAILY_RETENTION_MONTH: u32 = 24;

/// Selectable gRPC compression of TiKV requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GrpcCompression {
  /// Send uncompressed request bodies.
  #[default]
  None,
  /// Compress request bodies above the configured minimum size.
  Gzip,
}

/// Request compression policy of the TiKV gRPC channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GrpcCompressionCfg {
  /// Selected algorithm.
  pub mode: GrpcCompression,
  /// Deflate level used by [`GrpcCompression::Gzip`].
  pub gzip_level: u8,
  /// Bodies smaller than this stay uncompressed.
  pub compress_min_byte: usize,
  /// Largest response body accepted after decompression.
  pub max_decode_byte: usize,
  /// Whether the client advertises the encodings it accepts.
  pub accept_encoding: bool,
}

impl Default for GrpcCompressionCfg {
  #[inline]
  fn default() -> Self {
    Self {
      mode: GrpcCompression::None,
      gzip_level: 2,
      compress_min_byte: 1024,
      max_decode_byte: 64 * 1024 * 1024,
      accept_encoding: true,
    }
  }
}

/// Retry backoff applied to retriable TiKV and PD requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffCfg {
  /// First sleep after a retriable failure.
  pub base_ms: u64,
  /// Ceiling of the exponential sleep.
  pub max_ms: u64,
  /// Attempts before the request is reported as failed.
  pub max_attempt: u32,
}

impl Default for BackoffCfg {
  #[inline]
  fn default() -> Self {
    Self {
      base_ms: 2,
      max_ms: 2_000,
      max_attempt: 12,
    }
  }
}

impl BackoffCfg {
  /// Delay of attempt `attempt`, with the first attempt using `base_ms`.
  #[must_use]
  pub const fn delay(self, attempt: u32) -> Duration {
    let shift = if attempt > 20 { 20 } else { attempt };
    let scaled = self.base_ms.saturating_mul(1_u64 << shift);
    Duration::from_millis(if scaled > self.max_ms {
      self.max_ms
    } else {
      scaled
    })
  }
}

/// Cold tier placeholder; the cold layer is disabled unless configured.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ColdStoreCfg {
  /// Object-store endpoint.
  pub endpoint: String,
  /// Bucket holding cold segments.
  pub bucket: String,
  /// Prefix inside the bucket.
  pub prefix: String,
  /// Local manifest cache directory.
  pub cache_dir: Option<PathBuf>,
}

/// Complete embedded engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyDbConfig {
  /// PD API endpoints; an empty list selects a local mock cluster.
  pub pd_endpoint_li: Vec<String>,
  /// Keyspace name.
  pub keyspace: String,
  /// Explicit keyspace identifier, or `None` to resolve it through PD.
  pub keyspace_id: Option<KeyspaceId>,
  /// Create the keyspace through the PD HTTP API when it is missing.
  pub auto_create_keyspace: bool,
  /// Globally unique compute-node identifier, or `None` to derive one at boot.
  pub node_id: Option<u32>,
  /// SQL worker core count; the instance also pins one Infra core.
  pub worker_core_cnt: usize,
  /// Explicit CPU ids; empty selects performance cores first.
  pub pin_cpu_li: Vec<u16>,
  /// Per-operator memory budget in bytes.
  pub work_mem: usize,
  /// Whether the Infra core subscribes to TiKV CDC.
  pub cdc_enabled: bool,
  /// Prefer the IME collation for text comparisons.
  pub ime_preferred: bool,
  /// First coprocessor paging size.
  pub paging_min: usize,
  /// Maximum coprocessor paging size.
  pub paging_max: usize,
  /// Whether region buckets may split a scan.
  pub enable_region_bucket: bool,
  /// Busy threshold above which a replica read falls back to the leader.
  pub replica_read_busy_threshold_ms: u64,
  /// Whether the client sends a fresh read check timestamp.
  pub enable_rc_check_ts: bool,
  /// TiKV resource group of user traffic.
  pub resource_group_external: String,
  /// TiKV resource group of internal maintenance traffic.
  pub resource_group_internal: String,
  /// Retry backoff policy.
  pub backoff_cfg: BackoffCfg,
  /// Creation-time template for `CREATE TENANT`; zero means unlimited.
  ///
  /// This is never a runtime hard cap: every session resolves its timeouts
  /// from the tenant, database, role and session layers.
  pub default_tenant_timeout: TimeoutCeiling,
  /// Auto-increment cache tuning.
  pub autoid: AutoIdCfg,
  /// Allocate an identity only after the conflict probe found no match.
  pub on_conflict_defer_autoid: bool,
  /// Transport security policy.
  pub tls_mode: TlsMode,
  /// Whether `tls_mode` came from an explicit operator setting.
  ///
  /// Only an inferred mode may be promoted to `Allow` when a certificate pair
  /// is present; `--tls-mode disabled` must stay disabled.
  pub tls_mode_explicit: bool,
  /// Server certificate path.
  pub tls_cert: Option<PathBuf>,
  /// Server private key path.
  pub tls_key: Option<PathBuf>,
  /// Plaintext PostgreSQL listener address.
  pub plain_listen: Option<SocketAddr>,
  /// Dedicated TLS PostgreSQL listener address.
  pub tls_listen: Option<SocketAddr>,
  /// TiKV gRPC compression.
  pub grpc_compression: GrpcCompressionCfg,
  /// Milliseconds between usage flushes.
  pub usage_flush_interval_ms: u64,
  /// Hourly usage retention in days.
  pub usage_hourly_retention_day: u32,
  /// Daily usage retention in months.
  pub usage_daily_retention_month: u32,
  /// Optional cold tier.
  pub cold_store: Option<ColdStoreCfg>,
}

impl Default for AnyDbConfig {
  #[inline]
  fn default() -> Self {
    Self {
      pd_endpoint_li: Vec::new(),
      keyspace: DEFAULT_KEYSPACE.to_owned(),
      keyspace_id: None,
      auto_create_keyspace: true,
      node_id: None,
      worker_core_cnt: 1,
      pin_cpu_li: Vec::new(),
      work_mem: DEFAULT_WORK_MEM,
      cdc_enabled: true,
      ime_preferred: false,
      paging_min: DEFAULT_PAGING_MIN,
      paging_max: DEFAULT_PAGING_MAX,
      enable_region_bucket: true,
      replica_read_busy_threshold_ms: 100,
      enable_rc_check_ts: true,
      resource_group_external: String::from("anydb_external"),
      resource_group_internal: String::from("anydb_internal"),
      backoff_cfg: BackoffCfg::default(),
      default_tenant_timeout: TimeoutCeiling::default(),
      autoid: AutoIdCfg::default(),
      on_conflict_defer_autoid: true,
      tls_mode: TlsMode::Disabled,
      tls_mode_explicit: false,
      tls_cert: None,
      tls_key: None,
      plain_listen: None,
      tls_listen: None,
      grpc_compression: GrpcCompressionCfg::default(),
      usage_flush_interval_ms: DEFAULT_USAGE_FLUSH_MS,
      usage_hourly_retention_day: DEFAULT_USAGE_HOURLY_RETENTION_DAY,
      usage_daily_retention_month: DEFAULT_USAGE_DAILY_RETENTION_MONTH,
      cold_store: None,
    }
  }
}

impl AnyDbConfig {
  /// Normalizes defaults that depend on other fields and validates invariants.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] for an empty core count, an inverted paging
  /// window or an invalid auto-increment cache.
  pub fn validate(mut self) -> Result<Self> {
    if self.worker_core_cnt == 0 {
      return Err(Error::Config("worker_core_cnt must be at least one".into()));
    }
    if self.work_mem == 0 {
      return Err(Error::Config("work_mem must be positive".into()));
    }
    if self.paging_min > self.paging_max {
      return Err(Error::Config(
        "paging_min must not exceed paging_max".into(),
      ));
    }
    if self.keyspace.is_empty() {
      return Err(Error::Config("keyspace must not be empty".into()));
    }
    self.autoid.validate()?;
    // A configured certificate pair implies `Allow`; an explicit `Require`
    // survives so a misconfigured deployment fails closed at startup.
    if !self.tls_mode_explicit
      && self.tls_mode == TlsMode::Disabled
      && self.tls_cert.is_some()
      && self.tls_key.is_some()
    {
      self.tls_mode = TlsMode::Allow;
    }
    if self.tls_mode != TlsMode::Disabled && (self.tls_cert.is_none() || self.tls_key.is_none()) {
      return Err(Error::Config(
        "tls_cert and tls_key are required unless tls_mode is disabled".into(),
      ));
    }
    Ok(self)
  }

  /// Keyspace prefix shared by every engine (`<prefix>_sys` and `<prefix>_<engine>`).
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    &self.keyspace
  }

  /// Whether the configuration targets the local deterministic cluster.
  #[inline]
  pub fn is_mock(&self) -> bool {
    self.pd_endpoint_li.is_empty()
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.worker_core_cnt + 1
  }
}
