//! Protocol-neutral engine configuration.
//!
//! Every knob is a plain value: the instance copies what it needs when a core
//! is assembled, so a caller can keep or mutate its configuration afterwards.

use core::ops::Deref;
use std::path::PathBuf;

use anydb_base::{AutoIdCfg, TimeoutCeiling};
pub use anydb_spi_type::{
  DEFAULT_PAGING_MAX, DEFAULT_PAGING_MIN, DEFAULT_USAGE_FLUSH_MS,
  DEFAULT_USAGE_HOURLY_RETENTION_DAY, DEFAULT_WORK_MEM, NodePluginCfg, PgCryptoCfg, RetryCfg,
  SharedEngineCfg,
};
use hio_conn::TlsMode;

use crate::error::{Error, Result};

/// Complete protocol-neutral engine configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnyDbConfig {
  /// Pure-value fields shared by every engine front end.
  pub shared: SharedEngineCfg,
  /// Creation-time template for `CREATE ORG`; zero means unlimited.
  ///
  /// This is never a runtime hard cap: every session resolves its timeouts
  /// from the org, database, role and session layers.
  pub default_org_timeout: TimeoutCeiling,
  /// Auto-increment cache tuning.
  pub autoid: AutoIdCfg,
  /// Transport security policy.
  pub tls_mode: TlsMode,
}

impl Default for AnyDbConfig {
  #[inline]
  fn default() -> Self {
    Self {
      shared: SharedEngineCfg::default(),
      default_org_timeout: TimeoutCeiling::default(),
      autoid: AutoIdCfg::default(),
      tls_mode: TlsMode::Disabled,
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
  /// Returns [`Error::Config`] for an empty keyspace name, an empty core
  /// count, an inverted paging or backoff window, or [`Error::AutoId`] for an
  /// invalid auto-increment cache.
  pub fn validate(self) -> Result<ValidatedConfig> {
    self.shared.validate().map_err(Error::config)?;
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

  /// Keyspace prefix shared by every engine (`<prefix>_sys` and `<prefix>_<engine>`).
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
}
