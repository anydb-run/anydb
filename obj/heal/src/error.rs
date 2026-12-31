//! Compact structured errors for healing and rebalancing jobs.

use core::mem::size_of;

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
  /// Operation exceeded the configured per-pass byte budget.
  #[error("byte budget exceeded: limit {limit}, actual {actual}")]
  BudgetExceeded {
    /// Configured maximum bytes per pass.
    limit: u64,
    /// Required or attempted bytes.
    actual: u64,
  },
}

/// Convenience result alias for healing and rebalancing calls.
pub type HealResult<T> = Result<T, HealErr>;

const _: () = {
  assert!(size_of::<HealErr>() <= 96);
};
