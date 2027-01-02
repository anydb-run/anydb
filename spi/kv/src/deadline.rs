//! Shared monotonic deadline validation helpers for KV implementations.

use anydb_spi_type::DeadlineMs;
use hio_trait::Clock;

use crate::{KvErr, KvResult};

const CLOCK_UNAVAILABLE_MSG: &str = "hio runtime monotonic clock unavailable";

/// Rejects a zero or already elapsed logical millisecond deadline against `now_ns`.
pub fn check_deadline_at_ns(deadline: Option<DeadlineMs>, now_ns: u64) -> KvResult<()> {
  let Some(limit) = deadline else {
    return Ok(());
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now_ms = now_ns / 1_000_000;
  if now_ms >= limit.get() {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

/// Rejects a zero or already elapsed logical millisecond deadline against `clock`.
pub fn check_deadline_ms(deadline: Option<DeadlineMs>, clock: &impl Clock) -> KvResult<()> {
  if deadline.is_none() {
    return Ok(());
  }
  check_deadline_at_ns(deadline, clock.now_ns())
}

/// Evaluates a fallible monotonic nanosecond clock lookup using [`check_deadline_ms`] semantics.
pub fn try_check_deadline_ms<E>(
  deadline: Option<DeadlineMs>,
  now_ns: impl FnOnce() -> Result<u64, E>,
) -> KvResult<()> {
  let Some(limit) = deadline else {
    return Ok(());
  };
  let now = now_ns().map_err(|_| KvErr::Internal(Box::from(CLOCK_UNAVAILABLE_MSG)))?;
  check_deadline_at_ns(Some(limit), now)
}

/// Converts an optional logical millisecond deadline into a monotonic nanosecond deadline
/// validated against `now_ns`.
pub fn deadline_ms_to_ns_at(deadline: Option<DeadlineMs>, now_ns: u64) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let limit_ns = limit.get().saturating_mul(1_000_000);
  if now_ns >= limit_ns {
    return Err(KvErr::LockTimeout);
  }
  Ok(Some(limit_ns))
}

/// Converts an optional logical millisecond deadline into a monotonic nanosecond deadline
/// validated against `clock`.
pub fn deadline_ms_to_ns(
  deadline: Option<DeadlineMs>,
  clock: &impl Clock,
) -> KvResult<Option<u64>> {
  if deadline.is_none() {
    return Ok(None);
  }
  deadline_ms_to_ns_at(deadline, clock.now_ns())
}

/// Evaluates a fallible monotonic nanosecond clock lookup using [`deadline_ms_to_ns`] semantics.
pub fn try_deadline_ms_to_ns<E>(
  deadline: Option<DeadlineMs>,
  now_ns: impl FnOnce() -> Result<u64, E>,
) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  let now = now_ns().map_err(|_| KvErr::Internal(Box::from(CLOCK_UNAVAILABLE_MSG)))?;
  deadline_ms_to_ns_at(Some(limit), now)
}
