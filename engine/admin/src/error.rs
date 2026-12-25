//! Error definitions for the shared R03 admin control plane.

use core::result;

use anydb_base::TimeoutKind;
use anydb_spi_kv::KvErr;
use anydb_spi_type::EngineId;
use anydb_usage::Error as UsageError;
use thiserror::Error;

/// Failure raised by control-plane operations across protocol engines.
#[derive(Debug, Error)]
pub enum Error {
  /// Session is not authenticated on a management plane.
  #[error("unauthenticated management session")]
  Unauthenticated,

  /// Authenticated principal lacks permission for the target operation or tenant.
  #[error("permission denied: {0}")]
  Forbidden(&'static str),

  /// Input parameter or identifier failed canonical validation.
  #[error("invalid argument: {0}")]
  InvalidInput(&'static str),

  /// Requested tenant does not exist.
  #[error("unknown tenant")]
  UnknownOrg,

  /// Duplicate tenant, database, or principal name in target scope.
  #[error("duplicate name")]
  DuplicateName,

  /// Requested CPU group does not exist or is invalid.
  #[error("unknown or invalid cpu group")]
  GroupNotFound,

  /// CPU budget must be strictly positive.
  #[error("cpu budget must be positive")]
  InvalidBudget,

  /// CPU group is not granted to the organization.
  #[error("cpu group is not granted to this organization")]
  GroupNotGranted,

  /// Engine adapter or data plane is unavailable.
  #[error("engine unavailable: {0}")]
  EngineUnavailable(EngineId),

  /// Optimistic concurrency or snapshot state conflict.
  #[error("conflict: {0}")]
  Conflict(&'static str),

  /// Cumulative usage reading regressed against an earlier snapshot.
  #[error("usage reading regressed against an earlier snapshot")]
  Regression,

  /// Usage or billing snapshot payload is invalid for its scope.
  #[error("invalid usage or billing snapshot")]
  Snapshot,

  /// Stored control-plane key or value is corrupted.
  #[error("corrupt control-plane record")]
  Corrupt,

  /// Deadline expired while executing a control-plane operation.
  #[error("control-plane timeout: {0:?}")]
  Timeout(TimeoutKind),

  /// Usage accounting failure.
  #[error(transparent)]
  Usage(#[from] UsageError),

  /// Underlying KV storage failure.
  #[error(transparent)]
  Kv(#[from] KvErr),

  /// JSON encoding or decoding failure (used by SQL/API front-ends).
  #[error(transparent)]
  Json(#[from] sonic_rs::Error),
}

/// Result alias for control-plane operations.
pub type Result<T> = result::Result<T, Error>;

impl From<anydb_base::Error> for Error {
  #[inline]
  fn from(err: anydb_base::Error) -> Self {
    match err {
      anydb_base::Error::Timeout(kind) => Self::Timeout(kind),
      _ => Self::Timeout(TimeoutKind::Statement),
    }
  }
}
