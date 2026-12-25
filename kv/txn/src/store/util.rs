//! Shared deadline check, stack-isolation, and LSM error mapping helpers for `LsmKvStore`.

use core::{future::Future, pin::Pin};

use anydb_kv_lsm::LsmErr;
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_type::DeadlineMs;

pub(super) fn check_deadline(deadline: Option<DeadlineMs>) -> KvResult<()> {
  if let Some(limit) = deadline {
    if limit.get() == 0 {
      return Err(KvErr::LockTimeout);
    }
    let now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    if now >= limit.get() {
      return Err(KvErr::LockTimeout);
    }
  }
  Ok(())
}

pub(super) fn deadline_to_ns(deadline: Option<DeadlineMs>) -> KvResult<Option<u64>> {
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

pub(super) fn map_lsm_err(err: LsmErr) -> KvErr {
  match err {
    LsmErr::Fenced { expected, actual } => KvErr::StaleEpoch { expected, actual },
    other => KvErr::Internal(other.to_string().into()),
  }
}

/// Boxes a heavy future onto the heap in debug builds so callers keep shallow poll frames.
#[cfg(debug_assertions)]
#[inline(never)]
pub(crate) fn cold_stack<F: Future>(fut: F) -> Pin<Box<F>> {
  Box::pin(fut)
}

/// Polls the future in place without heap allocation in release builds.
#[cfg(not(debug_assertions))]
#[inline]
pub(crate) fn cold_stack<F: Future>(fut: F) -> F {
  fut
}
