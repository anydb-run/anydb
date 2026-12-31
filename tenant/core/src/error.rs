//! Typed errors of the tenant control-plane implementation.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

use anydb_autoid::AutoIdErr;
use anydb_spi_kv::KvErr;
use anydb_spi_rel::RelErr;
use anydb_spi_tenant::TenantErr;

/// Result alias for tenant core operations.
pub type Result<T> = CoreResult<T, Error>;

/// Tenant core error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Tenant SPI contract error.
  Spi(TenantErr),
  /// Relational static-table engine error.
  Rel(RelErr),
  /// Underlying KV error.
  Kv(KvErr),
  /// Duplicate or conflicting row.
  Conflict,
  /// Requested record does not exist.
  NotFound,
  /// Record invariant violation.
  InvalidRow(&'static str),
  /// Gate blocks the operation (including fail-closed stale gate).
  GateBlocked,
  /// Caller lacks permission or capability.
  PermissionDenied,
  /// Requested operation is not supported.
  Unsupported(&'static str),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Spi(err) => fmt::Display::fmt(err, f),
      Self::Rel(err) => write!(f, "rel error: {err}"),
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

impl From<TenantErr> for Error {
  fn from(value: TenantErr) -> Self {
    Self::Spi(value)
  }
}

impl From<RelErr> for Error {
  fn from(value: RelErr) -> Self {
    match value {
      RelErr::AlreadyExists(_) | RelErr::UniqueViolation { .. } => Self::Conflict,
      RelErr::NotFound(_) => Self::NotFound,
      RelErr::Kv(kv_err) => Self::Kv(*kv_err),
      RelErr::TypeMismatch(_) => Self::InvalidRow("rel codec/type mismatch"),
      other => Self::Rel(other),
    }
  }
}

impl From<KvErr> for Error {
  fn from(value: KvErr) -> Self {
    Self::Kv(value)
  }
}

impl From<AutoIdErr> for Error {
  fn from(value: AutoIdErr) -> Self {
    match value {
      AutoIdErr::Kv(kv) => Self::Kv(kv),
      AutoIdErr::Timeout(_) => Self::Spi(TenantErr::Timeout),
      AutoIdErr::Conflict { .. } => Self::Spi(TenantErr::Unavailable(Box::from(value.to_string()))),
      other => Self::Spi(TenantErr::Backend(Box::from(other.to_string()))),
    }
  }
}

impl From<Error> for TenantErr {
  fn from(err: Error) -> Self {
    match err {
      Error::Spi(inner) => inner,
      // Only genuine uniqueness or already-exists collisions map to Conflict ("resource already exists").
      Error::Conflict | Error::Kv(KvErr::AlreadyExists) => Self::Conflict,
      Error::NotFound | Error::Kv(KvErr::KeyNotFound) => Self::NotFound,
      Error::Kv(KvErr::LockTimeout) => Self::Timeout,
      Error::Kv(KvErr::Undetermined) => Self::Undetermined,
      Error::Rel(rel @ (RelErr::SchemaFence(_) | RelErr::Serialization(_))) => {
        Self::Unavailable(rel.to_string().into_boxed_str())
      }
      Error::Kv(KvErr::Unavailable(msg)) => Self::Unavailable(msg),
      Error::Kv(
        kv @ (KvErr::Conflict
        | KvErr::VersionMismatch
        | KvErr::KeyLocked
        | KvErr::SnapshotTooOld
        | KvErr::StaleEpoch { .. }
        | KvErr::NotOwner { .. }),
      ) => Self::Unavailable(kv.to_string().into_boxed_str()),
      Error::GateBlocked => Self::GateBlocked,
      Error::PermissionDenied => Self::PermissionDenied,
      Error::InvalidRow(reason) => Self::InvalidRow(Box::from(reason)),
      Error::Unsupported(reason) => Self::InvalidArgument(reason),
      other => Self::Backend(other.to_string().into_boxed_str()),
    }
  }
}
