//! Typed errors for the mail control plane.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_spi_rel::RelErr;

/// Result alias for mail core operations.
pub type Result<T> = CoreResult<T, Error>;

/// Mail control-plane error.
#[derive(Debug)]
pub enum Error {
  /// Tenant SPI contract error.
  Spi(anydb_spi_tenant::TenantErr),
  /// Relational SPI error.
  Rel(RelErr),
  /// KV storage error.
  Kv(anydb_spi_kv::KvErr),
  /// Object store error.
  Obj(anydb_spi_obj::ObjErr),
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
  /// Mail routing or worker loop hop depth exceeded.
  LoopDepthExceeded,
  /// Recipient address is on the suppression list.
  Suppressed,
  /// Credential or encrypted secret failure.
  Crypto,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Spi(err) => fmt::Display::fmt(err, f),
      Self::Rel(err) => fmt::Display::fmt(err, f),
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
      Self::LoopDepthExceeded => f.write_str("mail loop hop depth exceeded"),
      Self::Suppressed => f.write_str("recipient address is suppressed"),
      Self::Crypto => f.write_str("mail secret encrypt or decrypt failed"),
    }
  }
}

impl CoreError for Error {}

impl From<anydb_spi_tenant::TenantErr> for Error {
  fn from(value: anydb_spi_tenant::TenantErr) -> Self {
    Self::Spi(value)
  }
}

impl From<RelErr> for Error {
  fn from(value: RelErr) -> Self {
    match value {
      RelErr::AlreadyExists(_) | RelErr::UniqueViolation { .. } => Self::Conflict,
      RelErr::Kv(err) => Self::Kv(*err),
      other => Self::Rel(other),
    }
  }
}

impl From<anydb_spi_kv::KvErr> for Error {
  fn from(value: anydb_spi_kv::KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<anydb_spi_obj::ObjErr> for Error {
  fn from(value: anydb_spi_obj::ObjErr) -> Self {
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
