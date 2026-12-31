//! Structured error types for cron parsing, storage, and scheduling.

use core::mem::size_of;

use cron_tick::Error as CronTickErr;
use thiserror::Error;

/// Compact structured cron error (`<= 24` bytes).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CronErr {
  /// Invalid cron expression syntax or out-of-range field.
  #[error("invalid cron expression: {0}")]
  InvalidExpr(Box<str>),
  /// Timezone offset outside `[-43200, 50400]` seconds.
  #[error("invalid timezone offset")]
  InvalidTz,
  /// Invalid request parameter value.
  #[error("invalid cron parameter: {0}")]
  InvalidParam(Box<str>),
  /// Target job identifier does not exist.
  #[error("cron job not found")]
  JobNotFound,
  /// Caller shard owner epoch is behind the authoritative epoch.
  #[error("shard owner epoch fenced")]
  EpochFenced,
  /// Claim token was superseded by lease takeover or generation mismatch.
  #[error("cron claim fenced")]
  ClaimFenced,
  /// Reusing the last representable generation would revive the previous lease.
  #[error("cron claim generation exhausted")]
  ClaimExhausted,
  /// Backing key is held by an active transaction lock; caller may retry.
  #[error("key locked")]
  KeyLocked,
  /// Synchronous plugin call staged an async operation for cooperative executor refill.
  #[error("cron async operation pending")]
  AsyncPending,
  /// Backing store failure.
  #[error("cron store error: {0}")]
  Store(Box<str>),
  /// Target execution failure.
  #[error("cron target error: {0}")]
  Target(Box<str>),
}

impl CronErr {
  /// Whether retrying the operation may succeed without an epoch or claim change.
  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::KeyLocked)
  }
}

impl From<CronTickErr> for CronErr {
  fn from(err: CronTickErr) -> Self {
    match err {
      CronTickErr::InvalidExpr(msg) => Self::InvalidExpr(msg),
      CronTickErr::InvalidTz => Self::InvalidTz,
    }
  }
}

/// Convenience result alias for cron SPI operations.
pub type CronResult<T> = Result<T, CronErr>;

const _: () = assert!(size_of::<CronErr>() <= 24);
