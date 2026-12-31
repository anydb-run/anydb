//! Compact typed errors for tenant control-plane contracts.

use core::{mem::size_of, result::Result as CoreResult};

use thiserror::Error;

/// Result alias for tenant SPI operations.
pub type TenantResult<T> = CoreResult<T, TenantErr>;

/// Typed contract errors (`<= 24` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum TenantErr {
  /// Identifier zero or otherwise invalid.
  #[error("invalid {0} identifier")]
  InvalidId(&'static str),
  /// Ancestor path would exceed the hard depth limit.
  #[error("tenant ancestor path depth exceeded")]
  DepthExceeded,
  /// Engine is not registered in the static hub.
  #[error("engine is not registered")]
  EngineNotRegistered,
  /// Resource name is rejected by an engine adapter.
  #[error("invalid resource name: {0}")]
  InvalidResourceName(Box<str>),
  /// Versioned configuration bytes are invalid.
  #[error("invalid engine config: {0}")]
  InvalidConfig(Box<str>),
  /// Credential payload is invalid.
  #[error("invalid credential payload")]
  InvalidCredential,
  /// Caller lacks the required capability.
  #[error("permission denied")]
  PermissionDenied,
  /// Tenant or engine gate blocks this operation.
  #[error("tenant gate blocked the operation")]
  GateBlocked,
  /// Quota would be exceeded.
  #[error("tenant quota exceeded")]
  QuotaExceeded,
  /// Resource was not found.
  #[error("resource not found")]
  NotFound,
  /// Resource already exists.
  #[error("resource already exists")]
  Conflict,
  /// Control-plane row violates uniqueness or layout constraints.
  #[error("invalid control-plane row: {0}")]
  InvalidRow(Box<str>),
  /// Generic invalid argument.
  #[error("invalid argument: {0}")]
  InvalidArgument(&'static str),
  /// Tenant backend failure.
  #[error("tenant backend error: {0}")]
  Backend(Box<str>),
  /// Backing storage commit outcome is unknown.
  #[error("tenant storage outcome undetermined")]
  Undetermined,
  /// Control plane or backing storage is temporarily unavailable.
  #[error("tenant backend unavailable: {0}")]
  Unavailable(Box<str>),
  /// Tenant lease failure.
  #[error("tenant lease error: {0}")]
  Lease(Box<str>),
  /// Caller cancelled the operation.
  #[error("operation cancelled")]
  Cancelled,
  /// Operation exceeded its deadline.
  #[error("operation timed out")]
  Timeout,
}

const _: () = assert!(size_of::<TenantErr>() <= 24);
