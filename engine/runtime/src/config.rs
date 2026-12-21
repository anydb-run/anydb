//! Embedded engine configuration.
//!
//! Every knob is a plain value: the instance copies what it needs when a core
//! is assembled, so a caller can keep or mutate its configuration afterwards.

use core::ops::Deref;
use std::{net::SocketAddr, path::PathBuf};

use anydb_autoid::AutoIdCfg;
use anydb_base::{KeyspaceId, TimeoutCeiling};
/// Retry policy shared with the TiKV client and every CDC reconnect loop.
///
/// The runtime does not redefine the backoff fields: `anydb_kv::RetryCfg` is
/// the single source, so a reconnect schedule and a request retry can never
/// drift apart.
pub use anydb_kv::{CoprCacheCfg, KeyspaceCodec, RetryCfg, RetryCfg as BackoffCfg};
use anydb_net::TlsMode;

use crate::error::{Error, Result};

/// Keyspace created by default, matching `core/base/src/scope.rs`.
pub const DEFAULT_KEYSPACE: &str = "anydb";
/// PD endpoint a configuration targets until an operator overrides it.
pub const DEFAULT_PD_ENDPOINT: &str = "127.0.0.1:2379";
/// One worker's operator memory budget: 64 MiB.
pub const DEFAULT_WORK_MEM: usize = 64 * 1024 * 1024;
/// Rows requested by the first coprocessor paging response.
pub const DEFAULT_PAGING_MIN: usize = 64;
/// Rows requested once the paging ramp reaches its ceiling.
pub const DEFAULT_PAGING_MAX: usize = 1024;
/// Default interval between two usage flushes.
pub const DEFAULT_USAGE_FLUSH_MS: u64 = 120_000;
/// Hourly usage buckets kept online.
pub const DEFAULT_USAGE_HOURLY_RETENTION_DAY: u32 = 90;
/// Default TiKV resource group of user traffic.
pub const DEFAULT_RESOURCE_GROUP_EXTERNAL: &str = "anydb_external";
/// Default TiKV resource group of internal maintenance traffic.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL: &str = "anydb_internal";
/// Default TiKV resource group of priority OLTP traffic.
pub const DEFAULT_RESOURCE_GROUP_OLTP_HIGH: &str = "anydb_oltp_high";
/// Default TiKV resource group of large scans, aggregation and bulk loads.
pub const DEFAULT_RESOURCE_GROUP_OLAP_BATCH: &str = "anydb_olap_batch";
/// Default TiKV resource group of throttled noisy-tenant traffic.
pub const DEFAULT_RESOURCE_GROUP_THROTTLED: &str = "anydb_throttled";
/// Default TiKV resource group of background DDL, GC and backfill work.
pub const DEFAULT_RESOURCE_GROUP_INTERNAL_BG: &str = "anydb_internal_bg";
/// Resource group reserved by TiKV; configuration must never fall back to it.
const RESERVED_RESOURCE_GROUP: &str = "default";

/// Traffic class used to select one TiKV resource group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TrafficClass {
  /// User-facing protocol traffic of authenticated orgs.
  External,
  /// Internal background work such as GC, sync and maintenance.
  Internal,
  /// Interactive priority OLTP work.
  OltpHigh,
  /// Standard OLTP work.
  OltpStd,
  /// Large scans, aggregation and bulk loads.
  OlapBatch,
  /// Throttled noisy-tenant work.
  Throttled,
  /// Internal metadata maintenance.
  InternalMeta,
  /// Internal DDL, GC and backfill work.
  InternalBg,
}

/// Validated fixed bounded pool of dedicated TiKV resource groups.
///
/// The policy is built only from server configuration and exposes no setter,
/// so a client protocol parameter cannot override the group of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceGroupPolicy {
  external: String,
  oltp_high: String,
  olap_batch: String,
  throttled: String,
  internal: String,
  internal_bg: String,
}

impl ResourceGroupPolicy {
  /// Validates and normalizes the pair of configured resource groups.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] when a name is empty, names the reserved
  /// `default` group or when both traffic classes share one group.
  pub fn new(external: &str, internal: &str) -> Result<Self> {
    Self::from_fields(
      external,
      DEFAULT_RESOURCE_GROUP_OLTP_HIGH,
      DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
      DEFAULT_RESOURCE_GROUP_THROTTLED,
      internal,
      DEFAULT_RESOURCE_GROUP_INTERNAL_BG,
    )
  }

  /// Validates the six bounded resource groups of the layered policy.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] when a name is empty, names the reserved
  /// `default` group or when two traffic layers share one group.
  pub fn from_fields(
    external: &str,
    oltp_high: &str,
    olap_batch: &str,
    throttled: &str,
    internal: &str,
    internal_bg: &str,
  ) -> Result<Self> {
    let field_li = [
      ("resource_group_external", external),
      ("resource_group_oltp_high", oltp_high),
      ("resource_group_olap_batch", olap_batch),
      ("resource_group_throttled", throttled),
      ("resource_group_internal", internal),
      ("resource_group_internal_bg", internal_bg),
    ];
    let mut name_li = [""; 6];
    for (idx, (field, name)) in field_li.iter().enumerate() {
      let name = check_resource_group(field, name)?;
      if let Some(prev) = name_li[..idx].iter().find(|prev| **prev == name) {
        return Err(Error::config(format!(
          "{field} conflicts with `{prev}`; every resource group must be distinct"
        )));
      }
      name_li[idx] = name;
    }
    let policy = Self {
      external: name_li[0].to_owned(),
      oltp_high: name_li[1].to_owned(),
      olap_batch: name_li[2].to_owned(),
      throttled: name_li[3].to_owned(),
      internal: name_li[4].to_owned(),
      internal_bg: name_li[5].to_owned(),
    };
    KeyspaceCodec::register_layered_resource_groups(policy.layered_groups());
    Ok(policy)
  }

  /// Resource group of user traffic.
  #[inline]
  pub fn external(&self) -> &str {
    &self.external
  }

  /// Resource group of internal background traffic.
  #[inline]
  pub fn internal(&self) -> &str {
    &self.internal
  }

  /// Resource group of priority OLTP traffic.
  #[inline]
  pub fn oltp_high(&self) -> &str {
    &self.oltp_high
  }

  /// Resource group of standard OLTP traffic.
  #[inline]
  pub fn oltp_std(&self) -> &str {
    &self.external
  }

  /// Resource group of large scans, aggregation and bulk loads.
  #[inline]
  pub fn olap_batch(&self) -> &str {
    &self.olap_batch
  }

  /// Resource group of throttled noisy-tenant traffic.
  #[inline]
  pub fn throttled(&self) -> &str {
    &self.throttled
  }

  /// Resource group of internal metadata maintenance.
  #[inline]
  pub fn internal_meta(&self) -> &str {
    &self.internal
  }

  /// Resource group of internal DDL, GC and backfill work.
  #[inline]
  pub fn internal_bg(&self) -> &str {
    &self.internal_bg
  }

  /// All six resource groups in registry layer order.
  #[inline]
  pub fn layered_groups(&self) -> [&str; 6] {
    [
      self.oltp_high(),
      self.oltp_std(),
      self.olap_batch(),
      self.throttled(),
      self.internal_meta(),
      self.internal_bg(),
    ]
  }

  /// Resource group of one traffic class.
  #[inline]
  pub fn group(&self, class: TrafficClass) -> &str {
    match class {
      TrafficClass::External | TrafficClass::OltpStd => self.oltp_std(),
      TrafficClass::Internal | TrafficClass::InternalMeta => self.internal_meta(),
      TrafficClass::OltpHigh => self.oltp_high(),
      TrafficClass::OlapBatch => self.olap_batch(),
      TrafficClass::Throttled => self.throttled(),
      TrafficClass::InternalBg => self.internal_bg(),
    }
  }
}

/// Normalizes and validates one configured resource group name.
fn check_resource_group<'a>(field: &str, name: &'a str) -> Result<&'a str> {
  let name = name.trim();
  if name.is_empty() {
    return Err(Error::config(format!("{field} must not be empty")));
  }
  if name.eq_ignore_ascii_case(RESERVED_RESOURCE_GROUP) {
    return Err(Error::config(format!(
      "{field} must not name the reserved `{RESERVED_RESOURCE_GROUP}` group"
    )));
  }
  Ok(name)
}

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

/// Complete embedded engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyDbConfig {
  /// PD API endpoints; at least one is required.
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
  /// Prefer the IME collation for text comparisons.
  pub ime_preferred: bool,
  /// First coprocessor paging size.
  pub paging_min: usize,
  /// Maximum coprocessor paging size.
  pub paging_max: usize,
  /// Explicit client-side coprocessor cache capacity and admission policy.
  pub copr_cache: CoprCacheCfg,
  /// Whether region buckets may split a scan.
  pub enable_region_bucket: bool,
  /// Busy threshold above which a replica read falls back to the leader.
  pub replica_read_busy_threshold_ms: u64,
  /// Whether the client sends a fresh read check timestamp.
  pub enable_rc_check_ts: bool,
  /// TiKV resource group of user traffic.
  pub resource_group_external: String,
  /// TiKV resource group of priority OLTP traffic.
  pub resource_group_oltp_high: String,
  /// TiKV resource group of large scans, aggregation and bulk loads.
  pub resource_group_olap_batch: String,
  /// TiKV resource group of throttled noisy-tenant traffic.
  pub resource_group_throttled: String,
  /// TiKV resource group of internal maintenance traffic.
  pub resource_group_internal: String,
  /// TiKV resource group of background DDL, GC and backfill work.
  pub resource_group_internal_bg: String,
  /// Retry and reconnect backoff policy.
  pub backoff_cfg: BackoffCfg,
  /// Creation-time template for `CREATE ORG`; zero means unlimited.
  ///
  /// This is never a runtime hard cap: every session resolves its timeouts
  /// from the org, database, role and session layers.
  pub default_org_timeout: TimeoutCeiling,
  /// Auto-increment cache tuning.
  pub autoid: AutoIdCfg,
  /// Allocate an identity only after the conflict probe found no match.
  pub on_conflict_defer_autoid: bool,
  /// Transport security policy.
  pub tls_mode: TlsMode,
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
}

impl Default for AnyDbConfig {
  #[inline]
  fn default() -> Self {
    Self {
      pd_endpoint_li: vec![String::from(DEFAULT_PD_ENDPOINT)],
      keyspace: DEFAULT_KEYSPACE.to_owned(),
      keyspace_id: None,
      auto_create_keyspace: true,
      node_id: None,
      worker_core_cnt: 1,
      pin_cpu_li: Vec::new(),
      work_mem: DEFAULT_WORK_MEM,
      ime_preferred: false,
      paging_min: DEFAULT_PAGING_MIN,
      paging_max: DEFAULT_PAGING_MAX,
      copr_cache: CoprCacheCfg::DEFAULT,
      enable_region_bucket: true,
      replica_read_busy_threshold_ms: 100,
      enable_rc_check_ts: true,
      resource_group_external: String::from(DEFAULT_RESOURCE_GROUP_EXTERNAL),
      resource_group_oltp_high: String::from(DEFAULT_RESOURCE_GROUP_OLTP_HIGH),
      resource_group_olap_batch: String::from(DEFAULT_RESOURCE_GROUP_OLAP_BATCH),
      resource_group_throttled: String::from(DEFAULT_RESOURCE_GROUP_THROTTLED),
      resource_group_internal: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL),
      resource_group_internal_bg: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL_BG),
      backoff_cfg: BackoffCfg::default(),
      default_org_timeout: TimeoutCeiling::default(),
      autoid: AutoIdCfg::default(),
      on_conflict_defer_autoid: true,
      tls_mode: TlsMode::Disabled,
      tls_cert: None,
      tls_key: None,
      plain_listen: None,
      tls_listen: None,
      grpc_compression: GrpcCompressionCfg::default(),
      usage_flush_interval_ms: DEFAULT_USAGE_FLUSH_MS,
      usage_hourly_retention_day: DEFAULT_USAGE_HOURLY_RETENTION_DAY,
    }
  }
}

impl AnyDbConfig {
  /// Normalizes defaults that depend on other fields and validates invariants.
  ///
  /// The returned [`ValidatedConfig`] proves at the type level that every
  /// invariant held, so a downstream constructor never re-checks the same
  /// fields and cannot receive a half-validated value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] for an empty PD endpoint list, an empty core
  /// count, an inverted paging window or an invalid auto-increment cache.
  pub fn validate(mut self) -> Result<ValidatedConfig> {
    if self.pd_endpoint_li.is_empty() {
      return Err(Error::config("pd_endpoint_li must not be empty"));
    }
    if self.worker_core_cnt == 0 {
      return Err(Error::config("worker_core_cnt must be at least one"));
    }
    if self.work_mem == 0 {
      return Err(Error::config("work_mem must be positive"));
    }
    if self.paging_min > self.paging_max {
      return Err(Error::config("paging_min must not exceed paging_max"));
    }
    if self.keyspace.is_empty() {
      return Err(Error::config("keyspace must not be empty"));
    }
    let resource_group = ResourceGroupPolicy::from_fields(
      &self.resource_group_external,
      &self.resource_group_oltp_high,
      &self.resource_group_olap_batch,
      &self.resource_group_throttled,
      &self.resource_group_internal,
      &self.resource_group_internal_bg,
    )?;
    self.resource_group_external = resource_group.external().to_owned();
    self.resource_group_oltp_high = resource_group.oltp_high().to_owned();
    self.resource_group_olap_batch = resource_group.olap_batch().to_owned();
    self.resource_group_throttled = resource_group.throttled().to_owned();
    self.resource_group_internal = resource_group.internal().to_owned();
    self.resource_group_internal_bg = resource_group.internal_bg().to_owned();
    self.autoid.validate()?;
    if !self.copr_cache.is_valid() {
      return Err(Error::config(
        "copr_cache.max_result_byte must be positive and not exceed copr_cache.capacity_byte",
      ));
    }
    let tls = match (self.tls_mode, self.tls_cert.clone(), self.tls_key.clone()) {
      (TlsMode::Disabled, ..) => TlsPolicy::Disabled,
      (mode, Some(cert), Some(key)) => TlsPolicy::Enabled { mode, cert, key },
      (..) => {
        return Err(Error::config(
          "tls_cert and tls_key are required unless tls_mode is disabled",
        ));
      }
    };
    Ok(ValidatedConfig {
      inner: self,
      tls,
      resource_group,
    })
  }

  /// Validates the resource group pair without consuming the configuration.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Config`] for an unusable resource group configuration.
  pub fn resource_group_policy(&self) -> Result<ResourceGroupPolicy> {
    ResourceGroupPolicy::from_fields(
      &self.resource_group_external,
      &self.resource_group_oltp_high,
      &self.resource_group_olap_batch,
      &self.resource_group_throttled,
      &self.resource_group_internal,
      &self.resource_group_internal_bg,
    )
  }

  /// Validated client-side coprocessor cache configuration.
  #[inline]
  #[must_use]
  pub const fn copr_cache_cfg(&self) -> CoprCacheCfg {
    self.copr_cache
  }

  /// Keyspace prefix shared by every engine (`<prefix>_sys` and `<prefix>_<engine>`).
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    &self.keyspace
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.worker_core_cnt + 1
  }
}

/// Transport security policy proven by [`AnyDbConfig::validate`].
///
/// The three loose fields of [`AnyDbConfig`] collapse into one enum, so a TLS
/// listener either receives a complete certificate pair or is disabled; a
/// half-configured listener is unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsPolicy {
  /// Plaintext only.
  Disabled,
  /// Secure listeners with the validated certificate pair.
  Enabled {
    /// Selected TLS mode.
    mode: TlsMode,
    /// Server certificate path.
    cert: PathBuf,
    /// Server private key path.
    key: PathBuf,
  },
}

impl TlsPolicy {
  /// Whether TLS listeners are enabled.
  #[inline]
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    matches!(self, Self::Enabled { .. })
  }

  /// Selected mode, or [`TlsMode::Disabled`] for a plaintext policy.
  #[inline]
  #[must_use]
  pub const fn mode(&self) -> TlsMode {
    match self {
      Self::Disabled => TlsMode::Disabled,
      Self::Enabled { mode, .. } => *mode,
    }
  }
}

/// Configuration that passed [`AnyDbConfig::validate`].
///
/// Keeping the proof in the type prevents a later constructor from accepting a
/// raw [`AnyDbConfig`] whose TLS pair, paging window or core count was never
/// checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedConfig {
  inner: AnyDbConfig,
  tls: TlsPolicy,
  resource_group: ResourceGroupPolicy,
}

impl Deref for ValidatedConfig {
  type Target = AnyDbConfig;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.inner
  }
}

impl ValidatedConfig {
  /// Borrows the validated configuration.
  #[inline]
  #[must_use]
  pub const fn as_inner(&self) -> &AnyDbConfig {
    &self.inner
  }

  /// Consumes the wrapper and returns the validated configuration.
  #[inline]
  #[must_use]
  pub fn into_inner(self) -> AnyDbConfig {
    self.inner
  }

  /// Transport security policy derived from the validated fields.
  #[inline]
  #[must_use]
  pub const fn tls_policy(&self) -> &TlsPolicy {
    &self.tls
  }

  /// Validated TiKV resource group policy.
  #[inline]
  #[must_use]
  pub const fn resource_groups(&self) -> &ResourceGroupPolicy {
    &self.resource_group
  }

  /// Keyspace prefix shared by every engine.
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    self.inner.keyspace_prefix()
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  #[must_use]
  pub const fn core_cnt(&self) -> usize {
    self.inner.core_cnt()
  }
}
