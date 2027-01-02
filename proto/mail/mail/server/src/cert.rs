//! Dynamic SNI TLS certificate store with bounded TTL caching, `tls_cert_store`
//! hot-refresh, strong LKG fallback, and disk mtime/inode polling fallback.

#[path = "cert_kv.rs"]
mod cert_kv;

use core::{future::Future, result::Result as CoreResult, str::from_utf8};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
  fs::{self, File},
  io::Read,
  path::{Path, PathBuf},
  rc::Rc,
  time::UNIX_EPOCH,
};

use anydb_mail_core::DkimKeyring;
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_spi_rel::{DecodedKey, decode_kv_key};
pub use cert_kv::{
  SealedTlsCertRow, TLS_CERT_STORE_TABLE_ID, TlsCertUpsertInput, TlsCertUpsertOutcome,
  decode_sealed_tls_cert_row, decode_tls_cert_handle, decode_tls_cert_tenant_index_key,
  decrypt_sealed_tls_row, encode_sealed_tls_cert_row, encode_tls_cert_handle, normalize_tls_host,
  remove_tls_cert_tenant_index_if_empty, scan_tenant_tls_certs_kv, tls_cert_aad, tls_cert_row_key,
  tls_cert_tenant_index_key, tls_cert_tenant_index_prefix, tls_pair_digest, upsert_tls_cert_kv,
  wildcard_host_for,
};
pub use hio_cert::{
  CertGuardError, CertPairValidator, HostCertUpsert, SniCertCacheCfg, SniCertStore,
  validate_pem_bundle_syntax,
};
use hio_cert_trait::{CertBundle, CertLoader, ExpiredCert};
use hio_exec::try_spawn_blocking;
use hio_fs::{FileFingerprint, FileReloader, FsDriver, ReloadErr, ReloadOutcome};

use crate::error::{Error, Result};

const DEFAULT_CACHE_MAX_ENTRIES: usize = 4096;
const DEFAULT_CACHE_TTL_MS: u64 = 5 * 60 * 1000;

/// Pre-loaded TLS certificate chain and private key PEM snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailCertSnapshot {
  /// Certificate chain in PEM encoding.
  pub cert_pem: String,
  /// Private key in PEM encoding.
  pub key_pem: String,
}

impl MailCertSnapshot {
  /// Creates one validated snapshot rejecting empty PEM contents.
  pub fn new(cert_pem: impl Into<String>, key_pem: impl Into<String>) -> Result<Self> {
    let cert_pem = cert_pem.into();
    let key_pem = key_pem.into();
    if cert_pem.trim().is_empty() {
      return Err(Error::Config("empty tls certificate pem"));
    }
    if key_pem.trim().is_empty() {
      return Err(Error::Config("empty tls key pem"));
    }
    Ok(Self { cert_pem, key_pem })
  }

  /// Converts the snapshot into a certificate loader serving the cached PEM pair.
  #[must_use]
  pub fn into_store(self) -> MailCertStore {
    MailCertStore::from_pem(self.cert_pem, self.key_pem)
  }
}

/// Configuration for [`MailCertStore`] bounded SNI caching and TTL refresh.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailCertCacheCfg {
  /// Maximum number of host entries held in the bounded S3-FIFO SNI cache.
  pub max_entries: usize,
  /// Entry refresh TTL in milliseconds (`0` disables periodic refresh checks).
  pub ttl_ms: u64,
}

impl Default for MailCertCacheCfg {
  fn default() -> Self {
    Self {
      max_entries: DEFAULT_CACHE_MAX_ENTRIES,
      ttl_ms: DEFAULT_CACHE_TTL_MS,
    }
  }
}

/// Normalizes configured certificate paths, rejecting half-configured pairs.
pub(crate) fn normalize_cert_path_pair<'a>(
  cert_path: Option<&'a str>,
  key_path: Option<&'a str>,
) -> Result<Option<(&'a str, &'a str)>> {
  let cert = cert_path.map(str::trim).filter(|s| !s.is_empty());
  let key = key_path.map(str::trim).filter(|s| !s.is_empty());
  match (cert, key) {
    (Some(cert), Some(key)) => Ok(Some((cert, key))),
    (Some(_), None) | (None, Some(_)) => Err(Error::Config(
      "tls_cert_path and tls_key_path must both be set",
    )),
    (None, None) => Ok(None),
  }
}

/// Reads and validates one PEM snapshot asynchronously without blocking the event loop.
pub async fn load_cert_snapshot_async<F, Fut, E>(
  cert_path: Option<&str>,
  key_path: Option<&str>,
  mut read_file: F,
) -> Result<Option<MailCertSnapshot>>
where
  F: FnMut(&str) -> Fut,
  Fut: Future<Output = CoreResult<String, E>>,
{
  let Some((cert_path, key_path)) = normalize_cert_path_pair(cert_path, key_path)? else {
    return Ok(None);
  };
  let cert_pem = read_file(cert_path)
    .await
    .map_err(|_| Error::Config("failed to read tls certificate"))?;
  let key_pem = read_file(key_path)
    .await
    .map_err(|_| Error::Config("failed to read tls key"))?;
  Ok(Some(MailCertSnapshot::new(cert_pem, key_pem)?))
}

/// SNI certificate store supporting exact + wildcard host lookup, bounded TTL
/// caching, `tls_cert_store` CDC hot-refresh, strong LKG fallback, and disk polling.
#[derive(Clone)]
pub struct MailCertStore {
  inner: SniCertStore,
}

impl MailCertStore {
  /// Creates an unconfigured certificate store without any PEM snapshot.
  #[must_use]
  pub fn empty() -> Self {
    Self::with_cfg(MailCertCacheCfg::default(), None)
  }

  /// Creates one certificate store with explicit cache policy and optional default snapshot.
  #[must_use]
  pub fn with_cfg(cfg: MailCertCacheCfg, default_snapshot: Option<MailCertSnapshot>) -> Self {
    let default_lkg = default_snapshot.map(|snap| (snap.cert_pem, snap.key_pem));
    let sni_cfg = SniCertCacheCfg::new()
      .with_max_entries(cfg.max_entries)
      .with_ttl_ms(cfg.ttl_ms);
    Self {
      inner: SniCertStore::new(sni_cfg, default_lkg),
    }
  }

  /// Overrides the logical clock floor in Unix milliseconds for deterministic expiry checks.
  #[cfg(feature = "test-support")]
  pub fn set_now_ms(&self, now_ms: u64) {
    self.inner.set_now_ms(now_ms);
  }

  /// Creates one certificate loader directly from already-loaded PEM contents.
  #[must_use]
  pub fn from_pem(cert_pem: impl Into<String>, key_pem: impl Into<String>) -> Self {
    Self::with_cfg(
      MailCertCacheCfg::default(),
      Some(MailCertSnapshot {
        cert_pem: cert_pem.into(),
        key_pem: key_pem.into(),
      }),
    )
  }

  /// Creates one certificate loader from PEM contents, rejecting empty values.
  pub fn try_from_pem(cert_pem: impl Into<String>, key_pem: impl Into<String>) -> Result<Self> {
    Self::from_snapshot(Some(MailCertSnapshot::new(cert_pem, key_pem)?))
  }

  /// Creates one certificate loader from an optional validated snapshot.
  pub fn from_snapshot(snapshot: Option<MailCertSnapshot>) -> Result<Self> {
    let validated = match snapshot {
      Some(snapshot) => Some(MailCertSnapshot::new(snapshot.cert_pem, snapshot.key_pem)?),
      None => None,
    };
    Ok(Self::with_cfg(MailCertCacheCfg::default(), validated))
  }

  /// Installs a strict `(cert_pem, key_pem)` cryptographic validator invoked before swaps.
  pub fn set_validator(&self, validator: CertPairValidator) {
    self.inner.set_validator(validator);
  }

  /// Returns the number of successful certificate bundle loads served.
  #[must_use]
  pub fn load_cnt(&self) -> u64 {
    self.inner.load_cnt()
  }

  /// Returns the number of SNI cache hits served from the bounded host table.
  #[must_use]
  pub fn hit_cnt(&self) -> u64 {
    self.inner.hit_cnt()
  }

  /// Returns how many times an LKG certificate was retained after a failed/stale refresh.
  #[must_use]
  pub fn lkg_fallback_cnt(&self) -> u64 {
    self.inner.lkg_fallback_cnt()
  }

  /// Returns how many invalid or mismatched certificate updates were rejected.
  #[must_use]
  pub fn reject_cnt(&self) -> u64 {
    self.inner.reject_cnt()
  }

  /// Returns the number of host entries currently cached in the SNI map.
  #[must_use]
  pub fn entry_cnt(&self) -> usize {
    self.inner.entry_cnt()
  }

  /// Returns whether a default snapshot or any SNI host certificate is loaded.
  #[must_use]
  pub fn has_snapshot(&self) -> bool {
    self.inner.has_snapshot()
  }

  /// Returns the cached default PEM chain and key pair, if present.
  #[must_use]
  pub fn snapshot(&self) -> Option<(String, String)> {
    self.inner.snapshot()
  }

  /// Validates `(cert_pem, key_pem)` against built-in PEM syntax and optional validator.
  pub fn validate_pair(&self, cert_pem: &str, key_pem: &str) -> Result<()> {
    self
      .inner
      .validate_pair(cert_pem, key_pem)
      .map_err(map_guard_err)
  }

  /// Replaces the default fallback snapshot only after strict validation, keeping LKG on error.
  pub fn replace_default_validated(&self, cert_pem: &str, key_pem: &str) -> Result<bool> {
    self
      .inner
      .replace_default_validated(cert_pem, key_pem)
      .map_err(map_guard_err)
  }

  /// Validates and installs an unsealed `(tenant_id, host_norm, cert_pem, key_pem)` entry.
  /// Preserves any existing LKG entry unchanged if validation fails, expires, regresses version,
  /// or attempts a cross-tenant overwrite.
  pub fn upsert_host_validated(&self, input: HostCertUpsert<'_>) -> Result<bool> {
    self
      .inner
      .upsert_host_validated(input)
      .map_err(map_guard_err)
  }

  /// Decrypts `row.key_enc` via `keyring`, validates the pair, and atomically refreshes cache.
  /// Any decryption or validation error preserves the previous LKG certificate untouched.
  pub fn apply_sealed_row(
    &self,
    keyring: &DkimKeyring,
    row: &SealedTlsCertRow,
    now_ms: u64,
  ) -> Result<bool> {
    let host_norm = normalize_tls_host(&row.host_norm)
      .ok_or(Error::Config("invalid host_norm in sealed tls row"))?;
    let key_pem = match decrypt_sealed_tls_row(keyring, row) {
      Ok(key_pem) => key_pem,
      Err(err) => {
        self.inner.record_host_reject(&host_norm, true);
        return Err(err);
      }
    };
    self.upsert_host_validated(HostCertUpsert {
      tenant_id: row.tenant_id,
      raw_host: &host_norm,
      cert_pem: &row.cert_pem,
      key_pem: &key_pem,
      version: row.version,
      not_before_ms: row.not_before_ms,
      not_after_ms: row.not_after_ms,
      now_ms,
    })
  }

  /// Applies one committed KV [`CdcEvent`] for `tls_cert_store`, returning the affected host name.
  pub fn apply_cdc_event(
    &self,
    keyring: &DkimKeyring,
    event: &CdcEvent,
    now_ms: u64,
  ) -> Result<Option<String>> {
    let Some(DecodedKey::Row {
      table,
      shard: _,
      handle,
    }) = decode_kv_key(&event.key)?
    else {
      return Ok(None);
    };
    if table != TLS_CERT_STORE_TABLE_ID {
      return Ok(None);
    }
    match event.op {
      CdcOp::Put => {
        let Some(raw) = event.val.as_deref() else {
          self.inner.record_reject();
          return Err(Error::Config("tls_cert_store CDC put missing value"));
        };
        let row = decode_sealed_tls_cert_row(&event.key, raw)?;
        let changed = self.apply_sealed_row(keyring, &row, now_ms)?;
        Ok(changed.then_some(row.host_norm))
      }
      CdcOp::Delete => {
        let (tenant_id, host_norm) = decode_tls_cert_handle(handle)?;
        Ok(self.inner.remove_host(tenant_id, &host_norm))
      }
    }
  }

  /// Resolves whether a cached exact or wildcard entry is stale relative to `ttl_ms`.
  #[must_use]
  pub fn is_host_ttl_expired(&self, raw_host: &str, now_ms: u64) -> bool {
    self.inner.is_host_ttl_expired(raw_host, now_ms)
  }

  /// Resolves exact SNI -> single-label `*.domain` wildcard -> default snapshot synchronously,
  /// evicting expired entries and falling back to LKG when available.
  pub fn load_sync(&self, host: Option<&str>) -> Result<Option<CertBundle>> {
    Ok(self.inner.load_sync(host))
  }

  /// Resolves exact SNI -> wildcard -> default snapshot at an explicit `now_ms` timestamp.
  pub fn load_sync_at(&self, host: Option<&str>, now_ms: u64) -> Result<Option<CertBundle>> {
    Ok(self.inner.load_sync_at(host, now_ms))
  }
}

impl Default for MailCertStore {
  fn default() -> Self {
    Self::empty()
  }
}

const MAX_CERT_FILE_BYTES: usize = 4 * 1024 * 1024;

fn stat_cert_blocking(path: &Path) -> CoreResult<FileFingerprint, ReloadErr> {
  let meta = fs::metadata(path)?;
  let mtime_ns = meta
    .modified()
    .ok()
    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
    .map_or(0_i64, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX));
  #[cfg(unix)]
  let ino = meta.ino();
  #[cfg(not(unix))]
  let ino = 0_u64;
  Ok(FileFingerprint {
    mtime_ns,
    ino,
    size: meta.len(),
  })
}

fn read_cert_blocking(path: &Path) -> CoreResult<(FileFingerprint, Vec<u8>), ReloadErr> {
  let fp = stat_cert_blocking(path)?;
  if fp.size > MAX_CERT_FILE_BYTES as u64 {
    return Err(ReloadErr::TooLarge {
      size: fp.size,
      max_bytes: MAX_CERT_FILE_BYTES,
    });
  }
  let mut buf = Vec::new();
  File::open(path)?
    .take((MAX_CERT_FILE_BYTES as u64).saturating_add(1))
    .read_to_end(&mut buf)?;
  if buf.len() > MAX_CERT_FILE_BYTES {
    return Err(ReloadErr::TooLarge {
      size: buf.len() as u64,
      max_bytes: MAX_CERT_FILE_BYTES,
    });
  }
  Ok((fp, buf))
}

async fn offload_fs<T: Send + 'static, F: FnOnce() -> CoreResult<T, ReloadErr> + Send + 'static>(
  job: F,
) -> CoreResult<T, ReloadErr> {
  try_spawn_blocking(job)
    .map_err(|_| ReloadErr::other_io())?
    .await
    .map_err(|_| ReloadErr::other_io())?
}

fn swap_cert_bytes(
  store: &MailCertStore,
  swapped: &mut bool,
  pair: [&[u8]; 2],
) -> Result<(String, String)> {
  let cp =
    from_utf8(pair[0]).map_err(|_| Error::Config("updated tls certificate is not valid utf-8"))?;
  let kp = from_utf8(pair[1]).map_err(|_| Error::Config("updated tls key is not valid utf-8"))?;
  *swapped = store.replace_default_validated(cp, kp)?;
  Ok((cp.to_owned(), kp.to_owned()))
}

fn finish_cert_reload(
  outcome: CoreResult<ReloadOutcome<'_, (String, String), Error>, ReloadErr>,
  swapped: bool,
) -> Result<bool> {
  match outcome {
    Err(ReloadErr::TooLarge { .. }) => {
      Err(Error::Config("tls certificate exceeds max reload size"))
    }
    Err(ReloadErr::Io(_)) => Err(Error::Config("failed to stat or read tls certificate file")),
    Ok(ReloadOutcome::Reloaded(_)) => Ok(swapped),
    Ok(ReloadOutcome::Rejected {
      err,
      first_for_digest: true,
    }) => Err(err.unwrap_or(Error::Config("invalid tls certificate pem payload"))),
    Ok(ReloadOutcome::Unchanged | ReloadOutcome::Rejected { .. }) => Ok(false),
  }
}

/// Disk mtime/inode polling fallback watcher preserving LKG snapshots on corrupt reloads.
pub struct MailCertDiskWatch {
  cert_path: PathBuf,
  key_path: PathBuf,
  reloader: FileReloader<(String, String), 2>,
}

impl MailCertDiskWatch {
  /// Constructs a watcher for `(cert_path, key_path)` backed by [`hio_fs::FileReloader`].
  #[must_use]
  pub fn new(cert_path: impl Into<PathBuf>, key_path: impl Into<PathBuf>) -> Self {
    Self {
      cert_path: cert_path.into(),
      key_path: key_path.into(),
      reloader: FileReloader::new(MAX_CERT_FILE_BYTES),
    }
  }

  /// Polls via `hio_fs::FileReloader` using blocking-pool offload (failing closed without an executor).
  pub async fn poll_if_changed(&mut self, store: &MailCertStore, _now_ms: u64) -> Result<bool> {
    let mut swapped = false;
    let (cert_p, key_p) = (&self.cert_path, &self.key_path);
    let outcome = self
      .reloader
      .reload_all_with(
        || {
          let (cp, kp) = (cert_p.clone(), key_p.clone());
          offload_fs(move || Ok([stat_cert_blocking(&cp)?, stat_cert_blocking(&kp)?]))
        },
        || {
          let (cp, kp) = (cert_p.clone(), key_p.clone());
          offload_fs(move || {
            let ((cfp, cbuf), (kfp, kbuf)) = (read_cert_blocking(&cp)?, read_cert_blocking(&kp)?);
            Ok(([cfp, kfp], [cbuf, kbuf]))
          })
        },
        |pair| swap_cert_bytes(store, &mut swapped, pair),
      )
      .await;
    finish_cert_reload(outcome, swapped)
  }

  /// Polls via `hio_fs::FileReloader` directly over an async [`FsDriver`].
  pub async fn poll_if_changed_with_driver<D: FsDriver>(
    &mut self,
    driver: &Rc<D>,
    store: &MailCertStore,
    _now_ms: u64,
  ) -> Result<bool> {
    let mut swapped = false;
    let paths = [self.cert_path.as_path(), self.key_path.as_path()];
    let outcome = self
      .reloader
      .reload_all(driver, &paths, |pair| {
        swap_cert_bytes(store, &mut swapped, pair)
      })
      .await;
    finish_cert_reload(outcome, swapped)
  }
}

/// Resolves the certificate store from preloaded snapshots without touching disk.
pub(crate) fn resolve_preloaded_cert_store(
  cert_path: Option<&str>,
  key_path: Option<&str>,
  snapshot: Option<&MailCertSnapshot>,
) -> Result<MailCertStore> {
  let paths = normalize_cert_path_pair(cert_path, key_path)?;
  if let Some(snapshot) = snapshot {
    return MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone());
  }
  if paths.is_some() {
    return Err(Error::Config(
      "tls certificate snapshot must be preloaded before worker assembly",
    ));
  }
  Ok(MailCertStore::empty())
}

impl CertLoader for MailCertStore {
  type Err = Error;

  async fn load(&self, host: Option<&str>) -> CoreResult<Option<CertBundle>, Self::Err> {
    self.load_sync(host)
  }

  async fn remove(&self, _cert: &ExpiredCert<'_>) -> CoreResult<(), Self::Err> {
    Ok(())
  }
}

fn map_guard_err(err: CertGuardError) -> Error {
  Error::Config(err.message())
}
