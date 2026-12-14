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

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget};
use anydb_ddl::{GcAdvance, GcQueue, GcRun, GcTarget, Result as DdlResult};
use anydb_kv::{GcCoordinator, GcPd, KvClient};
use hio_sync::AbortToken;

use super::{cdc::CdcFeedSpi, cluster::CoreClusterRuntime};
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

/// Advances and drains `slot` without holding a `RefCell` borrow across `.await`.
async fn advance_gc_queue<P: GcPd, B: KvClient>(
  slot: &RefCell<CatalogGcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  run: GcRun<'_>,
) -> DdlResult<usize> {
  let mut guard = QueueGuard::take(slot);
  guard.queue.advance_and_drain(gc, pd, backend, run).await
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
  advance_gc_queue(slot, gc, pd, backend, run)
    .await
    .map_err(Error::from)
}

/// Advances and drains one keyspace with per-task backend routing.
async fn advance_gc_routed<P: GcPd, B: KvClient>(
  slot: &RefCell<CatalogGcQueue>,
  pd: &P,
  target_li: &[GcTarget<'_, B>],
  scan: &GcTarget<'_, B>,
  run: GcRun<'_>,
) -> DdlResult<usize> {
  let mut guard = QueueGuard::take(slot);
  guard
    .queue
    .advance_and_drain_routed(target_li, &scan.coordinator, pd, scan.backend, run)
    .await
}

impl<B: KvClient, G: GcPd, S: CdcFeedSpi> CoreClusterRuntime<B, G, S> {
  /// Advances the control-plane GC safe point and drains one eligible batch.
  ///
  /// `budget` is the deadline shared by every storage call of this tick; the
  /// caller passes its own budget instead of the runtime inventing one.
  ///
  /// # Errors
  ///
  /// Returns the GC advance/drain failure.
  pub async fn advance_gc(
    &self,
    policy: GcAdvance,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    if policy.ttl <= 0 {
      return Err(Error::config("gc ttl must be positive"));
    }
    // Every enabled slot is a routing target, so a task is destroyed through
    // the backend named in its row instead of the backend whose task page
    // happened to contain it.
    let mut target_li = Vec::with_capacity(1 + EngineKind::ALL.len());
    target_li.push(GcTarget::new(KeyspaceSlot::Sys, self.keyspace.sys()));
    for engine in EngineKind::ALL {
      if let Some(backend) = self.keyspace.engine(engine) {
        target_li.push(GcTarget::new(KeyspaceSlot::Engine(engine), backend));
      }
    }
    let run = GcRun {
      policy,
      budget,
      abort,
    };
    let mut done = 0_usize;
    for scan in &target_li {
      done += advance_gc_routed(&self.gc_queue, &*self.gc, &target_li, scan, run)
        .await
        .map_err(Error::from)?;
    }
    Ok(done)
  }
}
