//! Typed errors for the domain verification service.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for verification operations.
pub type Result<T> = CoreResult<T, Error>;

/// Domain verification error.
#[derive(Debug)]
pub enum Error {
  /// Mail control-plane error.
  Mail(anydb_mail_core::Error),
  /// KV storage error.
  Kv(anydb_kv_spi::KvErr),
  /// System table projection error.
  Table(anydb_tenant_spi::TableError),
  /// Configuration or argument error.
  Config(&'static str),
  /// Event emission error.
  Event(String),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Mail(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::Config(reason) => write!(f, "dns verify configuration error: {reason}"),
      Self::Event(reason) => write!(f, "dns verify event error: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_mail_core::Error> for Error {
  fn from(value: anydb_mail_core::Error) -> Self {
    Self::Mail(value)
  }
}

impl From<anydb_kv_spi::KvErr> for Error {
  fn from(value: anydb_kv_spi::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_tenant_spi::TableError> for Error {
  fn from(value: anydb_tenant_spi::TableError) -> Self {
    Self::Table(value)
  }
}
