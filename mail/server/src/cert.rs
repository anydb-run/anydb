//! Domain TLS certificate loader for `hio_smtp::SmtpCertSpi`.

use std::{cell::RefCell, fs, result::Result as StdResult};

use hio_cert_trait::{CertBundle, CertLoader, ExpiredCert};

use crate::error::{Error, Result};

/// SNI certificate loader reading configured PEM chain and key files.
pub struct MailCertStore {
  cert_path: Option<String>,
  key_path: Option<String>,
  load_cnt: RefCell<u64>,
}

impl MailCertStore {
  /// Creates one certificate loader with optional PEM file paths.
  #[must_use]
  pub fn new(cert_path: Option<String>, key_path: Option<String>) -> Self {
    Self {
      cert_path,
      key_path,
      load_cnt: RefCell::new(0),
    }
  }

  /// Returns the number of successful certificate file loads.
  #[must_use]
  pub fn load_cnt(&self) -> u64 {
    *self.load_cnt.borrow()
  }

  /// Loads the configured PEM chain and key pair, if any.
  pub fn load_sync(&self, _host: Option<&str>) -> Result<Option<CertBundle>> {
    let (Some(cert_path), Some(key_path)) = (&self.cert_path, &self.key_path) else {
      return Ok(None);
    };
    let cert = fs::read_to_string(cert_path).map_err(|_| Error::Config("read tls certificate"))?;
    let key = fs::read_to_string(key_path).map_err(|_| Error::Config("read tls key"))?;
    *self.load_cnt.borrow_mut() += 1;
    Ok(Some(CertBundle::pem(cert, key)))
  }
}

impl CertLoader for MailCertStore {
  type Err = Error;

  async fn load(&self, host: Option<&str>) -> StdResult<Option<CertBundle>, Self::Err> {
    self.load_sync(host)
  }

  async fn remove(&self, _cert: &ExpiredCert<'_>) -> StdResult<(), Self::Err> {
    Ok(())
  }
}
