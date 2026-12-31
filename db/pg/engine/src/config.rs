//! Embedded PostgreSQL engine configuration.

use core::ops::Deref;
use std::{net::SocketAddr, path::PathBuf};

use anydb_autoid::AutoIdCfg;
use anydb_base::TimeoutCeiling;
pub use anydb_spi_type::{
  DEFAULT_KEYSPACE, DEFAULT_PAGING_MAX, DEFAULT_PAGING_MIN, DEFAULT_USAGE_FLUSH_MS,
  DEFAULT_USAGE_HOURLY_RETENTION_DAY, DEFAULT_WORK_MEM, NodePluginCfg, PgCryptoCfg, RetryCfg,
  SharedEngineCfg,
};
pub use anydb_store::{
  DEFAULT_RESOURCE_GROUP_EXTERNAL, DEFAULT_RESOURCE_GROUP_INTERNAL,
  DEFAULT_RESOURCE_GROUP_INTERNAL_BG, DEFAULT_RESOURCE_GROUP_OLAP_BATCH,
  DEFAULT_RESOURCE_GROUP_OLTP_HIGH, DEFAULT_RESOURCE_GROUP_THROTTLED, ResourceGroupPolicy,
  TrafficClass,
};
use anydb_usage::TenantQuotaPolicy;
use hio_conn::TlsMode;

use crate::{
  engine::{ADVISORY_LOCK_TTL_MS, DEFAULT_ORG_CACHE_BYTE_CAP, DEFAULT_ORG_CACHE_ENTRY_CAP},
  error::{Error, Result},
};

/// Default interval between two advisory-lease renewals: one third of the
/// advisory lease TTL.
pub const DEFAULT_ADVISORY_RENEW_MS: u64 = ADVISORY_LOCK_TTL_MS / 3;

/// Complete embedded PostgreSQL engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyDbConfig {
  /// Pure-value fields shared by every engine front end.
  pub shared: SharedEngineCfg,
  /// Resource group of user traffic.
  pub resource_group_external: String,
  /// Resource group of priority OLTP traffic.
  pub resource_group_oltp_high: String,
  /// Resource group of large scans, aggregation and bulk loads.
  pub resource_group_olap_batch: String,
  /// Resource group of throttled noisy-tenant traffic.
  pub resource_group_throttled: String,
  /// Resource group of internal maintenance traffic.
  pub resource_group_internal: String,
  /// Resource group of background DDL, GC and backfill work.
  pub resource_group_internal_bg: String,
  /// Creation-time timeout ceiling template for tenants; zero means unlimited.
  pub default_org_timeout: TimeoutCeiling,
  /// Auto-increment cache tuning.
  pub autoid: AutoIdCfg,
  /// Allocate an identity only after the conflict probe found no match.
  pub on_conflict_defer_autoid: bool,
  /// Transport security policy.
  pub tls_mode: TlsMode,
  /// Plaintext PostgreSQL listener address.
  pub plain_listen: Option<SocketAddr>,
  /// Dedicated TLS PostgreSQL listener address.
  pub tls_listen: Option<SocketAddr>,
  /// Maximum resident entries retained in one worker core's org auth cache.
  pub org_cache_max_entry_cnt: usize,
  /// Maximum estimated byte footprint retained in one worker core's org auth cache.
  pub org_cache_max_byte_cnt: usize,
  /// Milliseconds between two background advisory-lease renewals.
  pub advisory_renew_interval_ms: u64,
  /// Multi-engine tenant shared-pool hard byte quota policies.
  pub tenant_quota_li: Vec<TenantQuotaPolicy>,
}

impl Default for AnyDbConfig {
  #[inline]
  fn default() -> Self {
    Self {
      shared: SharedEngineCfg::default(),
      resource_group_external: String::from(DEFAULT_RESOURCE_GROUP_EXTERNAL),
      resource_group_oltp_high: String::from(DEFAULT_RESOURCE_GROUP_OLTP_HIGH),
      resource_group_olap_batch: String::from(DEFAULT_RESOURCE_GROUP_OLAP_BATCH),
      resource_group_throttled: String::from(DEFAULT_RESOURCE_GROUP_THROTTLED),
      resource_group_internal: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL),
      resource_group_internal_bg: String::from(DEFAULT_RESOURCE_GROUP_INTERNAL_BG),
      default_org_timeout: TimeoutCeiling::default(),
      autoid: AutoIdCfg::default(),
      on_conflict_defer_autoid: true,
      tls_mode: TlsMode::Disabled,
      plain_listen: None,
      tls_listen: None,
      org_cache_max_entry_cnt: DEFAULT_ORG_CACHE_ENTRY_CAP,
      org_cache_max_byte_cnt: DEFAULT_ORG_CACHE_BYTE_CAP,
      advisory_renew_interval_ms: DEFAULT_ADVISORY_RENEW_MS,
      tenant_quota_li: Vec::new(),
    }
  }
}

impl AnyDbConfig {
  /// Sets the multi-engine tenant shared-pool hard byte quota policies.
  #[must_use]
  pub fn with_tenant_quota_li(mut self, policy_li: Vec<TenantQuotaPolicy>) -> Self {
    self.tenant_quota_li = policy_li;
    self
  }

  /// Validates invariants and returns a [`ValidatedConfig`].
  pub fn validate(mut self) -> Result<ValidatedConfig> {
    self.shared.validate().map_err(Error::config)?;
    if self.advisory_renew_interval_ms == 0 {
      return Err(Error::config("advisory_renew_interval_ms must be positive"));
    }
    if self.advisory_renew_interval_ms >= ADVISORY_LOCK_TTL_MS {
      return Err(Error::config(
        "advisory_renew_interval_ms must be smaller than ADVISORY_LOCK_TTL_MS",
      ));
    }
    let resource_group = self.resource_group_policy()?;
    self.resource_group_external = resource_group.external().to_owned();
    self.resource_group_oltp_high = resource_group.oltp_high().to_owned();
    self.resource_group_olap_batch = resource_group.olap_batch().to_owned();
    self.resource_group_throttled = resource_group.throttled().to_owned();
    self.resource_group_internal = resource_group.internal().to_owned();
    self.resource_group_internal_bg = resource_group.internal_bg().to_owned();
    self.autoid.validate()?;
    let tls = match (
      self.tls_mode,
      self.shared.tls_cert.clone(),
      self.shared.tls_key.clone(),
    ) {
      (TlsMode::Disabled, ..) => TlsPolicy::Disabled,
      (mode, Some(cert), Some(key)) => TlsPolicy::Enabled { mode, cert, key },
      (..) => {
        return Err(Error::config(
          "tls_cert and tls_key are required unless tls_mode is disabled",
        ));
      }
    };
    Ok(ValidatedConfig { inner: self, tls })
  }

  /// Validates the resource group policy without consuming the configuration.
  pub fn resource_group_policy(&self) -> Result<ResourceGroupPolicy> {
    ResourceGroupPolicy::from_fields(
      &self.resource_group_external,
      &self.resource_group_oltp_high,
      &self.resource_group_olap_batch,
      &self.resource_group_throttled,
      &self.resource_group_internal,
      &self.resource_group_internal_bg,
    )
    .map_err(Error::config)
  }

  /// Keyspace prefix shared by every engine.
  #[inline]
  #[must_use]
  pub fn keyspace_prefix(&self) -> &str {
    &self.shared.keyspace
  }

  /// Total pinned cores, including the dedicated Infra core.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.shared.worker_core_cnt + 1
  }
}

/// Transport security policy proven by [`AnyDbConfig::validate`].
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedConfig {
  inner: AnyDbConfig,
  tls: TlsPolicy,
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
