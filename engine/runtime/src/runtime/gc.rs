//! Catalog GC queue advancement shared by every engine front end.
//!
//! The queue itself is stateless: one advance pass advances keyspace safe
//! points against active barriers, drains every eligible catalog task, and
//! returns the retired count. The `RefCell` only serializes local calls, so no
//! borrow is held across an await.
//!
//! Every pass carries the caller's [`GcRun`], so the timeout budget of the tick
//! reaches the storage calls unchanged.

use core::{cell::RefCell, mem::take};

use anydb_ddl::{GcQueue, GcRun, GcTarget, SafePointPlane};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceCodec;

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

/// Advances the safe point of `keyspace` and drains eligible GC tasks.
///
/// # Errors
///
/// Returns a non-positive GC TTL configuration failure, or the advance/drain
/// failure.
pub async fn advance_gc<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  let mut guard = QueueGuard::take(slot);
  Ok(
    guard
      .queue
      .advance_and_drain(keyspace, safe_point, backend, run)
      .await?,
  )
}

/// Advances the safe point of `keyspace` and drains routed multi-keyspace targets.
///
/// # Errors
///
/// Returns a non-positive GC TTL configuration failure, or the advance/drain
/// failure.
pub async fn advance_gc_routed<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  target_li: &[GcTarget<'_, B>],
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  let mut guard = QueueGuard::take(slot);
  Ok(
    guard
      .queue
      .advance_and_drain_routed(target_li, keyspace, safe_point, backend, run)
      .await?,
  )
}
