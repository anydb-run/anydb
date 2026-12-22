//! Typed errors of the tenant control-plane implementation.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_kv_spi::KvErr;
use anydb_sys_table::Error as TableError;
use anydb_tenant_spi::Error as SpiError;

/// Result alias for tenant core operations.
pub type Result<T> = CoreResult<T, Error>;

/// Tenant core error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Tenant SPI contract error.
  Spi(SpiError),
  /// System table error.
  Table(TableError),
  /// Underlying KV error.
  Kv(KvErr),
  /// Duplicate or conflicting row.
  Conflict,
  /// Requested record does not exist.
  NotFound,
  /// Record invariant violation.
  InvalidRow(&'static str),
  /// Gate blocks the operation.
  GateBlocked,
  /// Caller lacks permission or capability.
  PermissionDenied,
  /// Requested operation is not supported yet.
  Unsupported(&'static str),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Spi(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => write!(f, "kv error: {err}"),
      Self::Conflict => f.write_str("tenant control-plane conflict"),
      Self::NotFound => f.write_str("tenant control-plane record not found"),
      Self::InvalidRow(reason) => write!(f, "invalid tenant record: {reason}"),
      Self::GateBlocked => f.write_str("tenant gate blocked the operation"),
      Self::PermissionDenied => f.write_str("permission denied"),
      Self::Unsupported(reason) => write!(f, "unsupported tenant operation: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<SpiError> for Error {
  fn from(value: SpiError) -> Self {
    Self::Spi(value)
  }
}

impl From<TableError> for Error {
  fn from(value: TableError) -> Self {
    match value {
      TableError::Conflict => Self::Conflict,
      TableError::NotFound => Self::NotFound,
      TableError::Contract(err) => Self::Spi(err),
      TableError::Kv(err) => Self::Kv(err),
      TableError::Decode(_) => Self::InvalidRow("system value decode failure"),
      TableError::InvalidKey(reason) => Self::InvalidRow(reason),
      TableError::Unsupported(reason) => Self::Unsupported(reason),
    }
  }
}

impl From<KvErr> for Error {
  fn from(value: KvErr) -> Self {
    Self::Kv(value)
  }
}

