//! Compact typed errors for tenant control-plane contracts.

use core::{error::Error as CoreError, fmt, result::Result as CoreResult};

/// Result alias for tenant SPI operations.
pub type Result<T> = CoreResult<T, Error>;

/// Typed contract errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// Identifier zero or otherwise invalid.
  InvalidId(&'static str),
  /// Ancestor path would exceed the hard depth limit.
  DepthExceeded,
  /// Engine is not registered in the static hub.
  EngineNotRegistered,
  /// Resource name is rejected by an engine adapter.
  InvalidResourceName(String),
  /// Versioned configuration bytes are invalid.
  InvalidConfig(String),
  /// Credential payload is invalid.
  InvalidCredential,
  /// Caller lacks the required capability.
  PermissionDenied,
  /// Tenant or engine gate blocks this operation.
  GateBlocked,
  /// Quota would be exceeded.
  QuotaExceeded,
  /// Resource was not found.
  NotFound,
  /// Resource already exists.
  Conflict,
  /// Table predicate is malformed or not supported.
  InvalidPredicate,
  /// Control-plane row violates uniqueness or layout constraints.
  InvalidRow(String),
  /// Generic invalid argument.
  InvalidArgument(&'static str),
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidId(kind) => write!(f, "invalid {kind} identifier"),
      Self::DepthExceeded => f.write_str("tenant ancestor path depth exceeded"),
      Self::EngineNotRegistered => f.write_str("engine is not registered"),
      Self::InvalidResourceName(name) => write!(f, "invalid resource name: {name}"),
      Self::InvalidConfig(reason) => write!(f, "invalid engine config: {reason}"),
      Self::InvalidCredential => f.write_str("invalid credential payload"),
      Self::PermissionDenied => f.write_str("permission denied"),
      Self::GateBlocked => f.write_str("tenant gate blocked the operation"),
      Self::QuotaExceeded => f.write_str("tenant quota exceeded"),
      Self::NotFound => f.write_str("resource not found"),
      Self::Conflict => f.write_str("resource already exists"),
      Self::InvalidPredicate => f.write_str("invalid table scan predicate"),
      Self::InvalidRow(reason) => write!(f, "invalid control-plane row: {reason}"),
      Self::InvalidArgument(arg) => write!(f, "invalid argument: {arg}"),
    }
  }
}

impl CoreError for Error {}
