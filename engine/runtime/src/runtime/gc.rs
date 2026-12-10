//! Catalog GC queue advancement shared by every engine front end.
//!
//! The queue itself is stateless: one advance pass reads the durable GC bound
//! from PD, drains every eligible catalog task and returns the count. The
//! `RefCell` only serializes local calls, so no borrow is held across an await.

use core::{cell::RefCell, mem::take};

use anydb_base::TimeoutBudget;
use anydb_catalog::SYS_GC_LEASE;
use anydb_ddl::{GcAdvance, GcQueue, GcRun, Result as DdlResult};
use anydb_kv::{GcCoordinator, GcPd, KvClient};
use hio_sync::AbortToken;

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub(crate) type CatalogGcQueue = GcQueue;

/// Advances and drains `slot` without holding a `RefCell` borrow across `.await`.
async fn advance_gc_queue<P: GcPd, B: KvClient>(
  slot: &RefCell<CatalogGcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  policy: GcAdvance,
  abort: &AbortToken,
) -> DdlResult<usize> {
  let mut taken = take(&mut *slot.borrow_mut());
  let res = taken
    .advance_and_drain(
      gc,
      pd,
      backend,
      GcRun {
        policy,
        budget: TimeoutBudget::empty(),
        abort,
      },
    )
    .await;
  *slot.borrow_mut() = taken;
  res
}

/// Advances and drains one batch through an already resolved GC source.
///
/// The source is a static generic, so a runtime that injected its own control
/// plane never inspects the storage enum to find a PD client.
pub async fn advance_gc_with_pd<P: GcPd, B: KvClient>(
  slot: &RefCell<CatalogGcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  policy: GcAdvance,
  abort: &AbortToken,
) -> Result<usize> {
  advance_gc_queue(slot, gc, pd, backend, policy, abort)
    .await
    .map_err(Error::Ddl)
}

impl<B: KvClient, G: GcPd> CoreClusterRuntime<B, G> {
  /// Advances the control-plane GC safe point and drains one eligible batch.
  ///
  /// # Errors
  ///
  /// Returns the GC advance/drain failure.
  pub async fn advance_gc(&self, policy: GcAdvance, abort: &AbortToken) -> Result<usize> {
    let gc = GcCoordinator::new(
      self.keyspace.sys_codec(),
      u16::try_from(SYS_GC_LEASE).unwrap_or(u16::MAX),
    );
    advance_gc_with_pd(
      &self.gc_queue,
      &gc,
      &*self.gc,
      self.keyspace.sys(),
      policy,
      abort,
    )
    .await
  }
}
