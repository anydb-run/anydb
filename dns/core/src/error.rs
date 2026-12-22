//! Typed errors for the DNS control plane.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for DNS core operations.
pub type Result<T> = CoreResult<T, Error>;

/// DNS control-plane error.
#[derive(Debug)]
pub enum Error {
  /// Tenant SPI contract error.
  Spi(anydb_spi_tenant::Error),
  /// System table error.
  Table(anydb_sys_table::Error),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// DNS wire library error.
  Wire(dns_wire::Error),
  /// IPv6 pool library error.
  V6(v6pool::Error),
  /// Duplicate or conflicting row.
  Conflict,
  /// Requested row does not exist.
  NotFound,
  /// Caller lacks permission.
  PermissionDenied,
  /// Record invariant violation.
  InvalidRow(&'static str),
  /// Invalid argument.
  InvalidArgument(&'static str),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Spi(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => write!(f, "kv error: {err}"),
      Self::Wire(err) => write!(f, "dns wire error: {err}"),
      Self::V6(err) => write!(f, "v6pool error: {err}"),
      Self::Conflict => f.write_str("dns control-plane conflict"),
      Self::NotFound => f.write_str("dns control-plane record not found"),
      Self::PermissionDenied => f.write_str("permission denied"),
      Self::InvalidRow(reason) => write!(f, "invalid dns record: {reason}"),
      Self::InvalidArgument(reason) => write!(f, "invalid dns argument: {reason}"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_spi_tenant::Error> for Error {
  fn from(value: anydb_spi_tenant::Error) -> Self {
    Self::Spi(value)
  }
}

impl From<anydb_sys_table::Error> for Error {
  fn from(value: anydb_sys_table::Error) -> Self {
    match value {
      anydb_sys_table::Error::Conflict => Self::Conflict,
      anydb_sys_table::Error::NotFound => Self::NotFound,
      anydb_sys_table::Error::Contract(err) => Self::Spi(err),
      anydb_sys_table::Error::Kv(err) => Self::Kv(err),
      anydb_sys_table::Error::Decode(_) => Self::InvalidRow("system value decode failure"),
      anydb_sys_table::Error::InvalidKey(reason) => Self::InvalidRow(reason),
      anydb_sys_table::Error::Unsupported(reason) => Self::InvalidArgument(reason),
    }
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    match value {
      anydb_spi_kv::KvErr::AlreadyExists | anydb_spi_kv::KvErr::Conflict => Self::Conflict,
      anydb_spi_kv::KvErr::KeyNotFound => Self::NotFound,
      other => Self::Kv(other),
    }
  }
}

impl From<dns_wire::Error> for Error {
  fn from(value: dns_wire::Error) -> Self {
    Self::Wire(value)
  }
}

impl From<v6pool::Error> for Error {
  fn from(value: v6pool::Error) -> Self {
    Self::V6(value)
  }
}
