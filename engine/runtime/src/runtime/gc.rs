//! Catalog GC queue advancement shared by every engine front end.
//!
//! The queue itself is stateless: one advance pass reads the durable GC bound
//! from PD, drains every eligible catalog task and returns the count. The
//! `RefCell` only serializes local calls, so no borrow is held across an await.
//!
//! Every pass carries the caller's [`GcRun`], so the timeout budget of the tick
//! reaches the storage calls unchanged. The runtime never substitutes an empty
//! budget: a caller that owns no deadline says so explicitly.

use core::{cell::RefCell, mem::take};

use anydb_ddl::{GcQueue, GcRun};
use anydb_kv::{GcCoordinator, GcPd, KvClient};

use crate::error::{Error, Result};

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub(crate) type CatalogGcQueue = GcQueue;

/// Restores the temporarily moved GC queue even when the drain is cancelled.
///
/// The queue is stateless apart from its last observed safe point, so losing it
/// on cancellation would only reset that watermark. Restoring it through the
/// guard keeps a cancelled tick from silently dropping the progress marker.
struct QueueGuard<'a> {
  slot: &'a RefCell<CatalogGcQueue>,
  queue: CatalogGcQueue,
}

impl<'a> QueueGuard<'a> {
  fn take(slot: &'a RefCell<CatalogGcQueue>) -> Self {
    Self {
      slot,
      queue: take(&mut *slot.borrow_mut()),
    }
  }
}

impl Drop for QueueGuard<'_> {
  fn drop(&mut self) {
    *self.slot.borrow_mut() = take(&mut self.queue);
  }
}

/// Advances and drains one batch through an already resolved GC source.
///
/// The source is a static generic, so a runtime that injected its own control
/// plane never inspects the storage enum to find a PD client. `run` owns the
/// caller's timeout budget and cancellation token and is forwarded unchanged.
///
/// # Errors
///
/// Returns a non-positive GC TTL configuration failure, or the advance/drain
/// failure.
pub async fn advance_gc_with_pd<P: GcPd, B: KvClient>(
  slot: &RefCell<CatalogGcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  let mut guard = QueueGuard::take(slot);
  Ok(guard.queue.advance_and_drain(gc, pd, backend, run).await?)
}
