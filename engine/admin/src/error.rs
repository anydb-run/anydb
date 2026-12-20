//! Error definitions for the shared `<prefix>_sys` admin control plane.

use core::result;

use anydb_base::EngineKind;
use anydb_kv::KvError;
use anydb_org::Error as OrgError;
use anydb_usage::Error as UsageError;
use thiserror::Error;

/// Failure raised by control-plane operations across protocol engines.
#[derive(Debug, Error)]
pub enum Error {
  /// Session is not authenticated on a management plane.
  #[error("unauthenticated management session")]
  Unauthenticated,

  /// Authenticated principal lacks permission for the target operation or org.
  #[error("permission denied: {0}")]
  Forbidden(&'static str),

  /// Input parameter or identifier failed canonical validation.
  #[error("invalid argument: {0}")]
  InvalidInput(&'static str),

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
  EngineUnavailable(EngineKind),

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

  /// Organization directory failure.
  #[error(transparent)]
  Org(#[from] OrgError),

  /// Usage accounting failure.
  #[error(transparent)]
  Usage(#[from] UsageError),

  /// Underlying TiKV client failure.
  #[error(transparent)]
  Kv(#[from] KvError),

  /// JSON encoding or decoding failure (used by SQL/API front-ends).
  #[error(transparent)]
  Json(#[from] sonic_rs::Error),
}

/// Result alias for control-plane operations.
pub type Result<T> = result::Result<T, Error>;
