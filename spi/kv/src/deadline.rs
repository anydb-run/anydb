//! Shared monotonic deadline validation helpers for KV implementations.

use anydb_spi_type::DeadlineMs;

use crate::{KvErr, KvResult};

/// Rejects a zero or already elapsed logical millisecond deadline.
pub fn check_deadline_ms(deadline: Option<DeadlineMs>) -> KvResult<()> {
  let Some(limit) = deadline else {
    return Ok(());
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now = hio_exec::try_now_ms()
    .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
  if now >= limit.get() {
    return Err(KvErr::LockTimeout);
  }
  Ok(())
}

/// Converts an optional logical millisecond deadline into a monotonic nanosecond deadline.
pub fn deadline_ms_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
  let Some(limit) = deadline else {
    return Ok(None);
  };
  if limit.get() == 0 {
    return Err(KvErr::LockTimeout);
  }
  let now_ns = hio_exec::try_now_ns()
    .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
  let limit_ns = limit.get().saturating_mul(1_000_000);
  if now_ns >= limit_ns {
    return Err(KvErr::LockTimeout);
  }
  Ok(Some(limit_ns))
}
