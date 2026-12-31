//! Shared deadline and error helpers for pessimistic lock requests.

use std::time::Duration;

use anydb_base::{LockStrength, TimeoutBudget, now_instant};
use anydb_spi_kv::{KvErr, LockMode};
use anydb_spi_type::DeadlineMs;

use crate::error::{Error, Result};

/// Whether a lock strength uses a shared lock.
#[inline]
pub(super) const fn is_shared(strength: LockStrength) -> bool {
  matches!(strength, LockStrength::Share | LockStrength::KeyShare)
}

/// Maps a SQL lock strength onto the KV lock mode.
#[inline]
pub(super) const fn lock_mode(strength: LockStrength) -> LockMode {
  if is_shared(strength) {
    LockMode::Shared
  } else {
    LockMode::Exclusive
  }
}

/// Maps a failed lock acquisition onto its SQLSTATE-bearing error.
pub(super) fn lock_error(err: KvErr) -> Error {
  match err {
    KvErr::KeyLocked => Error::LockUnavailable("row is locked by another transaction"),
    other => Error::from(other),
  }
}

/// Resolves the effective logical deadline for a lock acquisition attempt.
pub(super) fn lock_deadline(
  budget: TimeoutBudget,
  lock_wait_ms: u64,
) -> Result<Option<DeadlineMs>> {
  let effective = if budget.lock_deadline.is_none() && lock_wait_ms != 0 {
    let wait_deadline = now_instant().checked_add(Duration::from_millis(lock_wait_ms));
    budget.with_lock_deadline(wait_deadline)
  } else {
    budget
  };
  effective.effective_deadline_checked().map_err(Error::from)
}
