//! Structured failures of the auto-increment layer.

use core::result;

use anydb_base::{
  AutoIdCfgErr, Error as BaseError, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_SERIALIZATION_FAILURE, TimeoutBudget, TimeoutKind,
  kv_err_to_base, now_instant,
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

  /// Non-timeout base layer failure preserved without collapsing error class.
  #[error(transparent)]
  Base(BaseError),
}

const fn kv_err_timeout_kind(err: &KvErr) -> Option<TimeoutKind> {
  match err {
    KvErr::LockTimeout => Some(TimeoutKind::Lock),
    _ => None,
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
      Self::Kv(err) => err.sqlstate(),
      Self::Base(err) => err.sqlstate(),
      _ => SQLSTATE_INTERNAL_ERROR,
    }
  }

  /// Whether replaying the whole transaction may succeed.
  pub fn is_retryable(&self) -> bool {
    match self {
      Self::Conflict { .. } | Self::Base(BaseError::Conflict) => true,
      Self::Kv(err) => err.is_retryable(),
      _ => false,
    }
  }

  /// Timeout kind carried by the wrapped storage failure, if any.
  pub fn timeout_kind(&self) -> Option<TimeoutKind> {
    match self {
      Self::Timeout(kind) | Self::Base(BaseError::Timeout(kind)) => Some(*kind),
      Self::Kv(err) => kv_err_timeout_kind(err),
      _ => None,
    }
  }
}

impl From<AutoIdCfgErr> for AutoIdErr {
  #[inline]
  fn from(err: AutoIdCfgErr) -> Self {
    match err {
      AutoIdCfgErr::Capacity { cap } => Self::Capacity { cap },
      AutoIdCfgErr::Config { reason } => Self::Config { reason },
    }
  }
}

impl From<BaseError> for AutoIdErr {
  #[inline]
  fn from(err: BaseError) -> Self {
    match err {
      BaseError::Timeout(kind) => Self::Timeout(kind),
      other => Self::Base(other),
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
      AutoIdErr::Base(err) => err,
    }
  }
}

/// Fails fast when the caller statement budget already expired.
///
/// One helper is shared by the cache, allocator and store, so every allocation path
/// reports the same timeout kind.
pub(crate) fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  if let Some(kind) = budget.expired_kind(now_instant()) {
    return Err(AutoIdErr::Timeout(kind));
  }
  Ok(())
}
