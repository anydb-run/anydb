//! Catalog GC queue advancement shared by every engine front end.
//!
//! The queue itself is stateless: one advance pass reads the durable GC bound
//! from PD, drains every eligible catalog task and returns the count. The
//! `RefCell` only serializes local calls, so no borrow is held across an await.

use core::{cell::RefCell, mem::take};

use anydb_base::TimeoutBudget;
use anydb_ddl::{GcAdvance, GcQueue, GcRun, Result as DdlResult};
#[cfg(feature = "mock")]
use anydb_kv::KvBackend;
use anydb_kv::{GcCoordinator, GcPd, KvClient};
use hio_sync::AbortToken;

use super::cluster::CoreClusterRuntime;
use crate::error::{Error, Result};

/// Mutable queue of catalog rows awaiting safe-point destruction.
pub(crate) type CatalogGcQueue = GcQueue;

/// Advances and drains `slot` without holding a `RefCell` borrow across `.await`.
pub(crate) async fn advance_gc_queue<P: GcPd, B: KvClient>(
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

impl CoreClusterRuntime {
  /// Advances the control-plane GC safe point and drains one eligible batch.
  ///
  /// # Errors
  ///
  /// Returns a missing PD handle or the GC advance/drain failure.
  pub async fn advance_gc(&self, policy: GcAdvance, abort: &AbortToken) -> Result<usize> {
    let gc = self.gc_coordinator();
    let backend = self.keyspaces().sys();
    match (&self.real_pd, backend) {
      (Some(pd), _) => advance_gc_queue(&self.gc_queue, &gc, pd.as_ref(), backend, policy, abort)
        .await
        .map_err(Error::Ddl),
      #[cfg(feature = "mock")]
      (None, KvBackend::Mock(client)) => advance_gc_queue(
        &self.gc_queue,
        &gc,
        client.cluster(),
        backend,
        policy,
        abort,
      )
      .await
      .map_err(Error::Ddl),
      (None, _) => Err(Error::Config(String::from(
        "catalog GC requires a real PD client",
      ))),
    }
  }
}
