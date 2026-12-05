//! Structured failures of the auto-increment layer.

use core::result;

use anydb_base::{
  Error as AnydbBaseError, SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_INTERNAL_ERROR,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_IO_ERROR, SQLSTATE_NUMERIC_OUT_OF_RANGE,
  SQLSTATE_SERIALIZATION_FAILURE, TimeoutKind,
};
use anydb_kv::KvError;
use thiserror::Error;

/// Result alias carrying [`AutoIdErr`].
pub type Result<T> = result::Result<T, AutoIdErr>;

/// Failure raised by an auto-increment window or its cache.
#[derive(Debug, Error)]
pub enum AutoIdErr {
  /// The identifier type has no value left to allocate.
  #[error("auto-id space exhausted at {max}")]
  Overflow {
    /// Largest value the identifier type can represent.
    max: i64,
  },

  /// A cache capacity is zero or does not fit the `u32` slot index.
  #[error("auto-id cache capacity {cap} is out of range")]
  Capacity {
    /// Requested capacity.
    cap: usize,
  },

  /// The configuration violates one invariant.
  #[error("invalid auto-id configuration: {reason}")]
  Config {
    /// Human-readable reason.
    reason: &'static str,
  },

  /// A batch request cannot be served by the identifier type.
  #[error("invalid auto-id batch count {count}")]
  BadCount {
    /// Requested row count.
    count: u64,
  },

  /// A batch request asked for no rows.
  #[error("auto-id batch request must cover at least one row")]
  EmptyBatch,

  /// A stored watermark does not match the fixed-width encoding.
  #[error("malformed auto-id watermark")]
  CorruptWatermark,

  /// Every conditional update attempt observed a concurrent writer.
  #[error("auto-id watermark conflict after {attempt} attempts")]
  Conflict {
    /// Attempts spent before giving up.
    attempt: u32,
  },

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] anydb_kv::KvError),
}

impl AutoIdErr {
  /// PostgreSQL SQLSTATE of this failure.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Overflow { .. } => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::Conflict { .. }
      | Self::Kv(KvError::Conflict | KvError::KeyLocked(_))
      | Self::Kv(KvError::Base(AnydbBaseError::Conflict)) => SQLSTATE_SERIALIZATION_FAILURE,
      Self::BadCount { .. } | Self::EmptyBatch => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Kv(KvError::Timeout(kind)) => kind.sqlstate(),
      Self::Kv(KvError::Base(inner)) => inner.sqlstate(),
      Self::Kv(KvError::Flow(inner)) => inner
        .timeout_kind()
        .map_or(SQLSTATE_IO_ERROR, TimeoutKind::sqlstate),
      Self::Kv(KvError::Grpc(_)) => SQLSTATE_IO_ERROR,
      Self::Kv(KvError::Deadlock) => SQLSTATE_DEADLOCK_DETECTED,
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }
}
