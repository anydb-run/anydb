//! Structured failures of the auto-increment layer.

use core::result;
use std::{io, time::Instant};

use anydb_base::{
  Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE, SQLSTATE_NUMERIC_OUT_OF_RANGE,
  SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNIQUE_VIOLATION, TimeoutBudget, TimeoutKind,
};
use anydb_spi_kv::KvErr;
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

  /// A deadline expired before the reservation finished.
  #[error("{0}")]
  Timeout(TimeoutKind),

  /// The storage layer failed.
  #[error(transparent)]
  Kv(#[from] KvErr),
}

const fn kv_err_sqlstate(err: &KvErr) -> &'static str {
  match err {
    KvErr::Conflict | KvErr::KeyNotFound => SQLSTATE_SERIALIZATION_FAILURE,
    KvErr::KeyLocked => SQLSTATE_LOCK_NOT_AVAILABLE,
    KvErr::LockTimeout => TimeoutKind::Lock.sqlstate(),
    KvErr::AlreadyExists => SQLSTATE_UNIQUE_VIOLATION,
    KvErr::KeyTooLarge | KvErr::InvalidRange => SQLSTATE_INVALID_PARAMETER_VALUE,
    KvErr::StaleEpoch { .. } | KvErr::Unavailable(_) | KvErr::Internal(_) | _ => SQLSTATE_IO_ERROR,
  }
}

const fn kv_err_is_retryable(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict
      | KvErr::KeyLocked
      | KvErr::KeyNotFound
      | KvErr::StaleEpoch { .. }
      | KvErr::Unavailable(_)
  )
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
  }
}

fn kv_err_to_base(err: KvErr) -> BaseError {
  match err {
    KvErr::Conflict | KvErr::KeyLocked | KvErr::KeyNotFound | KvErr::AlreadyExists => {
      BaseError::Conflict
    }
    KvErr::LockTimeout => BaseError::Timeout(TimeoutKind::Lock),
    KvErr::KeyTooLarge | KvErr::InvalidRange => BaseError::KeyRange("invalid kv key or range"),
    KvErr::StaleEpoch { .. } => BaseError::Io(io::Error::other("stale storage epoch")),
    KvErr::Unavailable(msg) | KvErr::Internal(msg) => {
      BaseError::Io(io::Error::other(msg.into_string()))
    }
    other => BaseError::Io(io::Error::other(other.to_string())),
  }
}

impl AutoIdErr {
  /// PostgreSQL SQLSTATE of this failure.
  pub fn sqlstate(&self) -> &'static str {
    match self {
      Self::Overflow { .. } => SQLSTATE_NUMERIC_OUT_OF_RANGE,
      Self::Conflict { .. } => SQLSTATE_SERIALIZATION_FAILURE,
      Self::BadCount { .. } | Self::EmptyBatch => SQLSTATE_INVALID_PARAMETER_VALUE,
      Self::Timeout(kind) => kind.sqlstate(),
      Self::Kv(err) => kv_err_sqlstate(err),
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Whether replaying the whole transaction may succeed.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict { .. } => true,
      Self::Kv(err) => kv_err_is_retryable(err),
      _ => false,
    }
  }

  /// Timeout kind carried by the wrapped storage failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) => Some(*kind),
      Self::Kv(err) => kv_err_timeout_kind(err),
      _ => None,
    }
  }
}

impl From<AutoIdErr> for BaseError {
  fn from(err: AutoIdErr) -> Self {
    match err {
      AutoIdErr::Overflow { .. } => Self::NumericOutOfRange("auto-id"),
      AutoIdErr::Capacity { .. } => Self::LimitExceeded("auto-id cache capacity"),
      AutoIdErr::Config { reason } => Self::InvalidParameter(reason),
      AutoIdErr::BadCount { .. } => Self::InvalidParameter("auto-id batch count"),
      AutoIdErr::EmptyBatch => Self::InvalidParameter("auto-id batch must cover at least one row"),
      AutoIdErr::CorruptWatermark => Self::Codec("auto-id watermark"),
      AutoIdErr::Conflict { .. } => Self::Conflict,
      AutoIdErr::Timeout(kind) => Self::Timeout(kind),
      AutoIdErr::Kv(err) => kv_err_to_base(err),
    }
  }
}

/// Fails fast when the caller statement budget already expired.
///
/// One helper is shared by the cache, allocator and store, so every allocation path
/// reports the same timeout kind.
pub(crate) fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(AutoIdErr::Timeout(kind));
  }
  Ok(())
}
