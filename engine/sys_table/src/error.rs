//! Typed errors for system record table operations.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_spi_kv::KvErr;

/// Result alias for system table operations.
pub type Result<T> = CoreResult<T, Error>;

/// Typed system table error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Underlying KV failure.
  Kv(KvErr),
  /// Tenant contract validation failure.
  Contract(anydb_spi_tenant::Error),
  /// Duplicate primary or unique index row.
  Conflict,
  /// Requested row does not exist.
  NotFound,
  /// Unknown index id or malformed key.
  InvalidKey(&'static str),
  /// Stored value cannot be decoded.
  Decode(String),
  /// Requested scan shape is not supported by this table.
  Unsupported(&'static str),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Kv(err) => write!(f, "kv error: {err}"),
      Self::Contract(err) => fmt::Display::fmt(err, f),
      Self::Conflict => f.write_str("duplicate primary or unique index key"),
      Self::NotFound => f.write_str("system row not found"),
      Self::InvalidKey(reason) => write!(f, "invalid system table key: {reason}"),
      Self::Decode(reason) => write!(f, "system value decode failed: {reason}"),
      Self::Unsupported(reason) => write!(f, "unsupported system table request: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<KvErr> for Error {
  fn from(value: KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_spi_tenant::Error> for Error {
  fn from(value: anydb_spi_tenant::Error) -> Self {
    Self::Contract(value)
  }
}
