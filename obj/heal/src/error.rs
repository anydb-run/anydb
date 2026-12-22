//! Compact structured errors for healing and rebalancing jobs.

use thiserror::Error;

/// Error returned by [`crate::BitrotHealer`] or [`crate::PoolRebalancer`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HealErr {
  /// Erasure-coding codec error.
  #[error("ec error: {0}")]
  Ec(Box<str>),
  /// Underlying object store error.
  #[error("object store error: {0}")]
  Obj(Box<str>),
  /// Locator switch verification or persistence error.
  #[error("migration switch error: {0}")]
  Switch(Box<str>),
  /// Too many shards corrupted or missing to reconstruct the object.
  #[error("object unrecoverable")]
  Unrecoverable,
}

/// Convenience result alias for healing and rebalancing calls.
pub type HealResult<T> = Result<T, HealErr>;
