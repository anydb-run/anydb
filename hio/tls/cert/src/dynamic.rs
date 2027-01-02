//! Hot-refreshable SNI certificate store with tenant/version guards and LKG retention.

use core::{
  cell::{Cell, RefCell},
  future::{Future, ready},
  result::Result as CoreResult,
};
use std::rc::Rc;

use hio_cert_trait::{CertBundle, CertLoader, CertScope, ExpiredCert};
use s3fifo::S3Fifo;
use thiserror::Error as ThisError;
use x509_lite::{normalize_tls_host, wildcard_host_for};

use crate::pair::validate_pem_bundle_syntax;

const DEFAULT_SNI_CACHE_MAX_ENTRIES: usize = 4096;
const DEFAULT_SNI_CACHE_TTL_MS: u64 = 5 * 60 * 1000;

/// Rejection reason of one guarded SNI certificate update or validity check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ThisError)]
pub enum CertGuardError {
  /// The owning tenant identifier is zero.
  #[error("zero tenant_id for tls cert")]
  ZeroTenant,
  /// The host name is not a valid exact or single-label wildcard name.
  #[error("invalid host_norm for tls cert")]
  InvalidHost,
  /// The validity window is absent, reversed or zero-length.
  #[error("invalid tls cert validity window")]
  InvalidValidityWindow,
  /// The certificate validity has not started yet.
  #[error("tls cert is not yet valid")]
  NotYetValid,
  /// The certificate is at or past its validity end.
  #[error("expired tls cert")]
  Expired,
  /// The PEM framing or DER sequence header is malformed.
  #[error("invalid tls certificate pem payload")]
  InvalidPem,
  /// The optional cryptographic pair validator rejected the payload.
  #[error("tls certificate failed pair validation")]
  PairRejected,
  /// Another tenant already owns the same normalized host name.
  #[error("cross-tenant tls cert overwrite rejected")]
  CrossTenant,
  /// The incoming certificate version is older than the cached owner version.
  #[error("tls cert version rollback rejected")]
  VersionRollback,
  /// The incoming certificate reuses the cached version with different content.
  #[error("tls cert version conflict rejected")]
  VersionConflict,
}

impl CertGuardError {
  /// Returns the static diagnostic text used by callers such as `anydb_mail_server`.
  #[inline]
  #[must_use]
  pub const fn message(self) -> &'static str {
    match self {
      Self::ZeroTenant => "zero tenant_id for tls cert",
      Self::InvalidHost => "invalid host_norm for tls cert",
      Self::InvalidValidityWindow => "invalid tls cert validity window",
      Self::NotYetValid => "tls cert is not yet valid",
      Self::Expired => "expired tls cert",
      Self::InvalidPem => "invalid tls certificate pem payload",
      Self::PairRejected => "tls certificate failed pair validation",
      Self::CrossTenant => "cross-tenant tls cert overwrite rejected",
      Self::VersionRollback => "tls cert version rollback rejected",
      Self::VersionConflict => "tls cert version conflict rejected",
    }
  }
}

/// Pluggable strict `(cert_pem, key_pem)` validation callback (e.g. rustls key-pair check).
pub type CertPairValidator = Rc<dyn Fn(&str, &str) -> CoreResult<(), String>>;

/// Configuration for [`SniCertStore`] bounded host caching and TTL refresh checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SniCertCacheCfg {
  /// Maximum number of host entries held in the bounded S3-FIFO table.
  max_entries: usize,
  /// Entry refresh TTL in milliseconds (`0` disables periodic refresh checks).
  ttl_ms: u64,
}

impl SniCertCacheCfg {
  /// Builds the default bounded SNI cache policy.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      max_entries: DEFAULT_SNI_CACHE_MAX_ENTRIES,
      ttl_ms: DEFAULT_SNI_CACHE_TTL_MS,
    }
  }

  /// Bounds the number of cached exact and wildcard host entries.
  #[must_use]
  pub const fn with_max_entries(mut self, max_entries: usize) -> Self {
    self.max_entries = max_entries;
    self
  }

  /// Sets the entry refresh TTL in milliseconds; `0` disables TTL checks.
  #[must_use]
  pub const fn with_ttl_ms(mut self, ttl_ms: u64) -> Self {
    self.ttl_ms = ttl_ms;
    self
  }
}

impl Default for SniCertCacheCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Borrowed input payload for [`SniCertStore::upsert_host_validated`].
#[derive(Debug, Clone, Copy)]
pub struct HostCertUpsert<'a> {
  /// Owning non-zero tenant identifier.
  pub tenant_id: u64,
  /// Raw or normalized exact or single-label wildcard host name.
  pub raw_host: &'a str,
  /// Full certificate chain in PEM encoding.
  pub cert_pem: &'a str,
  /// Plaintext private key in PEM encoding.
  pub key_pem: &'a str,
  /// Monotonic certificate version for this host name.
  pub version: u64,
  /// Certificate validity start timestamp in milliseconds.
  pub not_before_ms: u64,
  /// Certificate validity end timestamp in milliseconds.
  pub not_after_ms: u64,
  /// Logical update timestamp in milliseconds.
  pub now_ms: u64,
}

/// One cached certificate and key pair.
struct CachedCertEntry {
  tenant_id: u64,
  host_norm: String,
  cert_pem: Rc<str>,
  key_pem: Rc<str>,
  version: u64,
  not_before_ms: u64,
  not_after_ms: u64,
  loaded_at_ms: u64,
  loaded_wall_ms: Option<u64>,
}

/// Cached default certificate and key pair in PEM encoding.
type LkgPemPair = (Rc<str>, Rc<str>);

struct SniCertState {
  cfg: SniCertCacheCfg,
  default_lkg: Option<LkgPemPair>,
  s3fifo: S3Fifo<String, CachedCertEntry>,
  validator: Option<CertPairValidator>,
}

impl SniCertState {
  fn new(cfg: SniCertCacheCfg, default_lkg: Option<(String, String)>) -> Self {
    let cap = cfg.max_entries.max(1);
    Self {
      cfg,
      default_lkg: default_lkg.map(|(cert, key)| (Rc::from(cert), Rc::from(key))),
      s3fifo: S3Fifo::new(cap),
      validator: None,
    }
  }

  fn insert_entry(&mut self, entry: CachedCertEntry) {
    let key = entry.host_norm.clone();
    let _ = self.s3fifo.insert(key, entry, 1);
  }
}

/// Single-core hot-refreshable SNI certificate store with LKG retention.
///
/// Exact hosts take precedence over single-label wildcard entries, which take
/// precedence over the optional default snapshot. Every update is guarded by
/// `(tenant_id, version)` ownership so a stale or cross-tenant write can never
/// replace a live certificate or clear the last-known-good snapshot.
#[derive(Clone)]
pub struct SniCertStore {
  state: Rc<RefCell<SniCertState>>,
  load_cnt: Rc<Cell<u64>>,
  hit_cnt: Rc<Cell<u64>>,
  lkg_fallback_cnt: Rc<Cell<u64>>,
  reject_cnt: Rc<Cell<u64>>,
  #[cfg(feature = "test-support")]
  now_override_ms: Rc<Cell<u64>>,
}

impl SniCertStore {
  /// Creates one store with explicit cache policy and optional default snapshot.
  #[must_use]
  pub fn new(cfg: SniCertCacheCfg, default_lkg: Option<(String, String)>) -> Self {
    Self {
      state: Rc::new(RefCell::new(SniCertState::new(cfg, default_lkg))),
      load_cnt: Rc::new(Cell::new(0)),
      hit_cnt: Rc::new(Cell::new(0)),
      lkg_fallback_cnt: Rc::new(Cell::new(0)),
      reject_cnt: Rc::new(Cell::new(0)),
      #[cfg(feature = "test-support")]
      now_override_ms: Rc::new(Cell::new(0)),
    }
  }

  /// Creates an empty store without a default snapshot.
  #[must_use]
  pub fn empty() -> Self {
    Self::new(SniCertCacheCfg::default(), None)
  }

  /// Overrides the logical clock floor in Unix milliseconds for deterministic expiry checks.
  #[cfg(feature = "test-support")]
  pub fn set_now_ms(&self, now_ms: u64) {
    self.now_override_ms.set(now_ms);
  }

  /// Installs a strict `(cert_pem, key_pem)` cryptographic validator invoked before swaps.
  pub fn set_validator(&self, validator: CertPairValidator) {
    self.state.borrow_mut().validator = Some(validator);
  }

  /// Number of successful certificate bundle loads served, including cache hits.
  #[must_use]
  pub fn load_cnt(&self) -> u64 {
    self.load_cnt.get()
  }

  /// Number of SNI cache hits served from the bounded host table.
  #[must_use]
  pub fn hit_cnt(&self) -> u64 {
    self.hit_cnt.get()
  }

  /// Number of times an LKG certificate was retained after a failed or stale refresh.
  #[must_use]
  pub fn lkg_fallback_cnt(&self) -> u64 {
    self.lkg_fallback_cnt.get()
  }

  /// Number of invalid, mismatched or unauthorized updates rejected.
  #[must_use]
  pub fn reject_cnt(&self) -> u64 {
    self.reject_cnt.get()
  }

  /// Number of host entries currently cached in the SNI table.
  #[must_use]
  pub fn entry_cnt(&self) -> usize {
    self.state.borrow().s3fifo.len()
  }

  /// Whether a default snapshot or any SNI host certificate is loaded.
  #[must_use]
  pub fn has_snapshot(&self) -> bool {
    let st = self.state.borrow();
    st.default_lkg.is_some() || !st.s3fifo.is_empty()
  }

  /// Returns the cached default PEM chain and key pair, if present.
  #[must_use]
  pub fn snapshot(&self) -> Option<(String, String)> {
    self
      .state
      .borrow()
      .default_lkg
      .as_ref()
      .map(|(cert, key)| (cert.to_string(), key.to_string()))
  }

  fn bump_reject(&self) {
    self.reject_cnt.set(self.reject_cnt.get().saturating_add(1));
  }

  /// Bumps `reject_cnt` for a payload that has no normalized host to inspect.
  pub fn record_reject(&self) {
    self.bump_reject();
  }

  fn bump_lkg_fallback(&self) {
    self
      .lkg_fallback_cnt
      .set(self.lkg_fallback_cnt.get().saturating_add(1));
  }

  /// Records one rejected update for `raw_host`, optionally bumping `reject_cnt`.
  ///
  /// An existing cached host increments `lkg_fallback_cnt` because its
  /// last-known-good certificate remains active.
  pub fn record_host_reject(&self, raw_host: &str, bump_reject: bool) {
    if bump_reject {
      self.bump_reject();
    }
    let Some(host_norm) = normalize_tls_host(raw_host) else {
      return;
    };
    if self.state.borrow().s3fifo.peek(&host_norm).is_some() {
      self.bump_lkg_fallback();
    }
  }

  /// Validates `(cert_pem, key_pem)` against shared PEM framing and the optional validator.
  ///
  /// # Errors
  ///
  /// Returns [`CertGuardError::InvalidPem`] for malformed PEM or
  /// [`CertGuardError::PairRejected`] when the installed validator rejects the pair.
  pub fn validate_pair(&self, cert_pem: &str, key_pem: &str) -> CoreResult<(), CertGuardError> {
    if validate_pem_bundle_syntax(cert_pem, key_pem).is_err() {
      self.bump_reject();
      return Err(CertGuardError::InvalidPem);
    }
    let validator = self.state.borrow().validator.clone();
    if let Some(check) = validator
      && check(cert_pem, key_pem).is_err()
    {
      self.bump_reject();
      return Err(CertGuardError::PairRejected);
    }
    Ok(())
  }

  /// Replaces the default fallback snapshot only after strict validation, keeping LKG on error.
  ///
  /// # Errors
  ///
  /// Returns the validation error while preserving the previous default snapshot.
  pub fn replace_default_validated(
    &self,
    cert_pem: &str,
    key_pem: &str,
  ) -> CoreResult<bool, CertGuardError> {
    if let Err(err) = self.validate_pair(cert_pem, key_pem) {
      if self.state.borrow().default_lkg.is_some() {
        self.bump_lkg_fallback();
      }
      return Err(err);
    }
    let mut st = self.state.borrow_mut();
    let unchanged = st
      .default_lkg
      .as_ref()
      .is_some_and(|(c, k)| c.as_ref() == cert_pem && k.as_ref() == key_pem);
    if unchanged {
      return Ok(false);
    }
    st.default_lkg = Some((Rc::from(cert_pem), Rc::from(key_pem)));
    Ok(true)
  }

  /// Validates and installs an unsealed `(tenant_id, host_norm, cert_pem, key_pem)` entry.
  ///
  /// Keeps the existing LKG entry untouched when validation fails, the certificate
  /// is outside `not_before_ms <= now_ms < not_after_ms`, the version is older or
  /// reuses a version with different content, or another tenant owns `host_norm`.
  ///
  /// # Errors
  ///
  /// Returns the [`CertGuardError`] describing why the update was rejected.
  pub fn upsert_host_validated(
    &self,
    input: HostCertUpsert<'_>,
  ) -> CoreResult<bool, CertGuardError> {
    let HostCertUpsert {
      tenant_id,
      raw_host,
      cert_pem,
      key_pem,
      version,
      not_before_ms,
      not_after_ms,
      now_ms,
    } = input;
    if tenant_id == 0 {
      self.bump_reject();
      return Err(CertGuardError::ZeroTenant);
    }
    let Some(host_norm) = normalize_tls_host(raw_host) else {
      self.bump_reject();
      return Err(CertGuardError::InvalidHost);
    };
    if not_after_ms == 0 || not_before_ms >= not_after_ms {
      self.record_host_reject(&host_norm, true);
      return Err(CertGuardError::InvalidValidityWindow);
    }
    if now_ms < not_before_ms {
      self.record_host_reject(&host_norm, true);
      return Err(CertGuardError::NotYetValid);
    }
    if now_ms >= not_after_ms {
      self.record_host_reject(&host_norm, true);
      return Err(CertGuardError::Expired);
    }
    if let Err(err) = self.validate_pair(cert_pem, key_pem) {
      self.record_host_reject(&host_norm, false);
      return Err(err);
    }
    let mut st = self.state.borrow_mut();
    if let Some(prev) = st.s3fifo.peek(&host_norm) {
      if prev.tenant_id != tenant_id {
        self.bump_reject();
        self.bump_lkg_fallback();
        return Err(CertGuardError::CrossTenant);
      }
      if version < prev.version {
        self.bump_reject();
        self.bump_lkg_fallback();
        return Err(CertGuardError::VersionRollback);
      }
      if version == prev.version {
        let identical = prev.not_before_ms == not_before_ms
          && prev.not_after_ms == not_after_ms
          && prev.cert_pem.as_ref() == cert_pem
          && prev.key_pem.as_ref() == key_pem;
        if identical {
          return Ok(false);
        }
        self.bump_reject();
        self.bump_lkg_fallback();
        return Err(CertGuardError::VersionConflict);
      }
    }
    st.insert_entry(CachedCertEntry {
      tenant_id,
      host_norm,
      cert_pem: Rc::from(cert_pem),
      key_pem: Rc::from(key_pem),
      version,
      not_before_ms,
      not_after_ms,
      loaded_at_ms: now_ms,
      loaded_wall_ms: try_wall_unix_ms(),
    });
    Ok(true)
  }

  /// Removes one cached host only when it is owned by `tenant_id`, returning its normalized name.
  pub fn remove_host(&self, tenant_id: u64, raw_host: &str) -> Option<String> {
    let host_norm = normalize_tls_host(raw_host)?;
    let mut st = self.state.borrow_mut();
    let owned = st
      .s3fifo
      .peek(&host_norm)
      .is_some_and(|entry| entry.tenant_id == tenant_id);
    if owned {
      st.s3fifo.remove(&host_norm);
      return Some(host_norm);
    }
    None
  }

  /// Resolves whether a cached exact or wildcard entry is stale relative to `ttl_ms`.
  #[must_use]
  pub fn is_host_ttl_expired(&self, raw_host: &str, now_ms: u64) -> bool {
    let Some(host_norm) = normalize_tls_host(raw_host) else {
      return false;
    };
    let st = self.state.borrow();
    if st.cfg.ttl_ms == 0 {
      return false;
    }
    st.s3fifo
      .peek(&host_norm)
      .or_else(|| wildcard_host_for(&host_norm).and_then(|w| st.s3fifo.peek(&w)))
      .is_some_and(|e| now_ms.saturating_sub(e.loaded_at_ms) >= st.cfg.ttl_ms)
  }

  /// Resolves exact SNI -> single-label wildcard -> default snapshot synchronously,
  /// evicting expired entries and falling back to LKG when available.
  #[must_use]
  pub fn load_sync(&self, host: Option<&str>) -> Option<CertBundle> {
    self.load_sync_inner(host, None)
  }

  /// Resolves exact SNI -> wildcard -> default snapshot at an explicit `now_ms` timestamp.
  #[must_use]
  pub fn load_sync_at(&self, host: Option<&str>, now_ms: u64) -> Option<CertBundle> {
    self.load_sync_inner(host, Some(now_ms))
  }

  fn load_sync_inner(
    &self,
    host: Option<&str>,
    explicit_now_ms: Option<u64>,
  ) -> Option<CertBundle> {
    let wall_now_ms = try_wall_unix_ms();
    #[cfg(feature = "test-support")]
    let now_override = self.now_override_ms.get();
    #[cfg(not(feature = "test-support"))]
    let now_override = 0;
    let mut saw_expired = false;
    let mut st = self.state.borrow_mut();
    if let Some(raw_host) = host
      && let Some(host_norm) = normalize_tls_host(raw_host)
    {
      // The exact slot answers first, then the single-label wildcard slot.
      let mut pending = Some((host_norm, CertScope::Exact));
      while let Some((key, scope)) = pending.take() {
        let (bundle, expired) = match st.s3fifo.get(&key) {
          None => (None, false),
          Some(entry) => {
            if is_entry_expired(entry, explicit_now_ms, now_override, wall_now_ms) {
              (None, true)
            } else {
              let bundle = CertBundle::pem(Rc::clone(&entry.cert_pem), Rc::clone(&entry.key_pem));
              (Some(bundle), false)
            }
          }
        };
        if let Some(bundle) = bundle {
          self.bump_hit_and_load(saw_expired);
          return Some(bundle.with_scope(scope));
        }
        if expired {
          st.s3fifo.remove(&key);
          saw_expired = true;
        }
        if scope == CertScope::Exact {
          pending = wildcard_host_for(&key).map(|wild| (wild, CertScope::Wildcard));
        }
      }
    }
    let Some((cert, key)) = st.default_lkg.clone() else {
      if saw_expired {
        self.bump_reject();
      }
      return None;
    };
    if saw_expired {
      self.bump_lkg_fallback();
    }
    self.load_cnt.set(self.load_cnt.get().saturating_add(1));
    Some(CertBundle::pem(cert, key).with_scope(CertScope::Default))
  }

  fn bump_hit_and_load(&self, saw_expired: bool) {
    self.hit_cnt.set(self.hit_cnt.get().saturating_add(1));
    self.load_cnt.set(self.load_cnt.get().saturating_add(1));
    if saw_expired {
      self.bump_lkg_fallback();
    }
  }
}

impl Default for SniCertStore {
  #[inline]
  fn default() -> Self {
    Self::empty()
  }
}

impl CertLoader for SniCertStore {
  type Err = CertGuardError;

  fn load(
    &self,
    host: Option<&str>,
  ) -> impl Future<Output = CoreResult<Option<CertBundle>, Self::Err>> {
    ready(Ok(self.load_sync(host)))
  }

  fn remove(&self, _cert: &ExpiredCert<'_>) -> impl Future<Output = CoreResult<(), Self::Err>> {
    ready(Ok(()))
  }
}

fn is_entry_expired(
  entry: &CachedCertEntry,
  explicit_now_ms: Option<u64>,
  now_override_ms: u64,
  wall_now_ms: Option<u64>,
) -> bool {
  let effective_now = match explicit_now_ms {
    Some(now_ms) => now_ms,
    None => {
      let wall_elapsed = match (entry.loaded_wall_ms, wall_now_ms) {
        (Some(loaded_wall), Some(now_wall)) => now_wall.saturating_sub(loaded_wall),
        _ => 0,
      };
      entry
        .loaded_at_ms
        .saturating_add(wall_elapsed)
        .max(now_override_ms)
    }
  };
  entry.not_after_ms <= effective_now
}

/// Reads the executor wall clock as Unix milliseconds when an executor is entered.
fn try_wall_unix_ms() -> Option<u64> {
  hio_exec::try_wall_clock_ms().ok()
}
