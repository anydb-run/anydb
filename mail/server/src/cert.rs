//! Domain TLS certificate loader for `hio_smtp::SmtpCertSpi`.

use core::{cell::RefCell, result::Result as CoreResult};
use std::fs;

use hio_cert_trait::{CertBundle, CertLoader, ExpiredCert};

use crate::error::{Error, Result};

type CertSnapshot = CoreResult<Option<(String, String)>, &'static str>;

fn read_cert_snapshot(cert_path: Option<&str>, key_path: Option<&str>) -> CertSnapshot {
  let (Some(cert_path), Some(key_path)) = (cert_path, key_path) else {
    return Ok(None);
  };
  let cert = fs::read_to_string(cert_path).map_err(|_| "read tls certificate")?;
  let key = fs::read_to_string(key_path).map_err(|_| "read tls key")?;
  Ok(Some((cert, key)))
}

/// SNI certificate loader serving pre-loaded PEM chain and key snapshots.
pub struct MailCertStore {
  snapshot: CertSnapshot,
  load_cnt: RefCell<u64>,
}

impl MailCertStore {
  /// Creates one certificate loader, eagerly pre-reading configured PEM files into memory
  /// so async TLS handshakes never block the event loop on disk I/O.
  #[must_use]
  pub fn new(cert_path: Option<String>, key_path: Option<String>) -> Self {
    let snapshot = read_cert_snapshot(cert_path.as_deref(), key_path.as_deref());
    Self {
      snapshot,
      load_cnt: RefCell::new(0),
    }
  }

  /// Creates one certificate loader directly from already-loaded PEM contents.
  #[must_use]
  pub fn from_pem(cert_pem: impl Into<String>, key_pem: impl Into<String>) -> Self {
    Self {
      snapshot: Ok(Some((cert_pem.into(), key_pem.into()))),
      load_cnt: RefCell::new(0),
    }
  }

  /// Returns the number of successful certificate snapshot loads.
  #[must_use]
  pub fn load_cnt(&self) -> u64 {
    *self.load_cnt.borrow()
  }

  /// Returns the pre-loaded PEM chain and key pair, if configured.
  pub fn load_sync(&self, _host: Option<&str>) -> Result<Option<CertBundle>> {
    match &self.snapshot {
      Ok(Some((cert, key))) => {
        *self.load_cnt.borrow_mut() += 1;
        Ok(Some(CertBundle::pem(cert.clone(), key.clone())))
      }
      Ok(None) => Ok(None),
      Err(msg) => Err(Error::Config(msg)),
    }
  }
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
