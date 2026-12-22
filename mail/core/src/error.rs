//! Typed errors for the mail control plane.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for mail core operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail control-plane error.
#[derive(Debug)]
pub enum Error {
  /// Tenant SPI contract error.
  Spi(anydb_tenant_spi::Error),
  /// System table error.
  Table(anydb_sys_table::Error),
  /// KV storage error.
  Kv(anydb_kv_spi::KvErr),
  /// Object store error.
  Obj(anydb_obj_api::ObjErr),
  /// Password KDF error.
  Kdf(drs_kdf::Error),
  /// DKIM key material error.
  Dkim(mail_auth_core::Error),
  /// Duplicate or conflicting row.
  Conflict,
  /// Requested row does not exist.
  NotFound,
  /// Tenant gate blocks the operation.
  GateBlocked,
  /// Caller lacks permission.
  PermissionDenied,
  /// Record invariant violation.
  InvalidRow(&'static str),
  /// Invalid request argument.
  InvalidArgument(&'static str),
  /// Unsupported operation.
  Unsupported(&'static str),
  /// Storage or count quota exceeded.
  QuotaExceeded,
  /// Credential or encrypted secret failure.
  Crypto,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Spi(err) => fmt::Display::fmt(err, f),
      Self::Table(err) => fmt::Display::fmt(err, f),
      Self::Kv(err) => write!(f, "kv error: {err}"),
      Self::Obj(err) => fmt::Display::fmt(err, f),
      Self::Kdf(err) => write!(f, "kdf error: {err}"),
      Self::Dkim(err) => write!(f, "dkim error: {err}"),
      Self::Conflict => f.write_str("mail control-plane conflict"),
      Self::NotFound => f.write_str("mail control-plane record not found"),
      Self::GateBlocked => f.write_str("tenant gate blocked mail operation"),
      Self::PermissionDenied => f.write_str("permission denied"),
      Self::InvalidRow(reason) => write!(f, "invalid mail record: {reason}"),
      Self::InvalidArgument(reason) => write!(f, "invalid mail argument: {reason}"),
      Self::Unsupported(reason) => write!(f, "unsupported mail operation: {reason}"),
      Self::QuotaExceeded => f.write_str("mail quota exceeded"),
      Self::Crypto => f.write_str("mail secret encrypt or decrypt failed"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_tenant_spi::Error> for Error {
  fn from(value: anydb_tenant_spi::Error) -> Self {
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
      anydb_sys_table::Error::Unsupported(reason) => Self::Unsupported(reason),
    }
  }
}

impl From<anydb_kv_spi::KvErr> for Error {
  fn from(value: anydb_kv_spi::KvErr) -> Self {
    match value {
      anydb_kv_spi::KvErr::AlreadyExists | anydb_kv_spi::KvErr::Conflict => Self::Conflict,
      anydb_kv_spi::KvErr::KeyNotFound => Self::NotFound,
      other => Self::Kv(other),
    }
  }
}

impl From<anydb_obj_api::ObjErr> for Error {
  fn from(value: anydb_obj_api::ObjErr) -> Self {
    Self::Obj(value)
  }
}

impl From<drs_kdf::Error> for Error {
  fn from(value: drs_kdf::Error) -> Self {
    Self::Kdf(value)
  }
}

impl From<mail_auth_core::Error> for Error {
  fn from(value: mail_auth_core::Error) -> Self {
    Self::Dkim(value)
  }
}

impl From<getrandom::Error> for Error {
  fn from(_value: getrandom::Error) -> Self {
    Self::Crypto
  }
}
