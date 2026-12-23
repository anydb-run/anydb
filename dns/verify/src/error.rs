//! Typed errors for the domain verification service.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for verification operations.
pub type Result<T> = CoreResult<T, Error>;

/// Domain verification error.
#[derive(Debug)]
pub enum Error {
  /// Relational catalog or transaction error.
  Rel(anydb_spi_rel::RelErr),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// Protocol event staging error.
  Proto(anydb_spi_proto::ProtoErr),
  /// Requested record does not exist.
  NotFound,
  /// Configuration or argument error.
  Config(&'static str),
  /// Encrypted DKIM secret failure.
  Crypto,
  /// Event emission error.
  Event(String),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Rel(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => fmt::Display::fmt(err, f),
      Self::Proto(err) => fmt::Display::fmt(err, f),
      Self::NotFound => f.write_str("mail verification target not found"),
      Self::Config(reason) => write!(f, "dns verify configuration error: {reason}"),
      Self::Crypto => f.write_str("dkim secret decryption failed"),
      Self::Event(reason) => write!(f, "dns verify event error: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_spi_rel::RelErr> for Error {
  fn from(value: anydb_spi_rel::RelErr) -> Self {
    match value {
      anydb_spi_rel::RelErr::NotFound(_) => Self::NotFound,
      other => Self::Rel(other),
    }
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    match value {
      anydb_spi_kv::KvErr::KeyNotFound => Self::NotFound,
      other => Self::Kv(other),
    }
  }
}

impl From<anydb_spi_proto::ProtoErr> for Error {
  fn from(value: anydb_spi_proto::ProtoErr) -> Self {
    Self::Proto(value)
  }
}
