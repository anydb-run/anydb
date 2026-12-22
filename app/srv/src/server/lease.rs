//! Tickless disconnect-grace sweeping for every engine auth plane.
//!
//! Connection slice liveness is bound directly to the compute node's
//! `SYS_NODE_LEASE` heartbeat (`expires_at_ms == u64::MAX`), so steady-state
//! active or idle connections require zero periodic `SYS_CONN_LEASE` RPCs.
//! This task only wakes when at least one disconnected scope awaits its
//! disconnect-grace flush; otherwise it parks on [`WakeTap`] with no timer.

use core::{future::Future, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_net::Shutdown;
use anydb_org::{
  ConnLeaseStore, DEFAULT_DISCONNECT_GRACE_MS, OrgLoader, OrgPlane, Result as OrgResult,
};
use anydb_pg_engine::{EmbedOrgStore, PgOrgAuth};
use anydb_spi_kv::KvStore;
use hio::{Either, select, try_spawn_local_in};
use hio_exec::sleep;
use hio_sync::{AbortSource, AbortToken};

use super::{hook::WakeTap, pg::sched::BACKGROUND_GROUP};

/// Minimum wait between disconnect-grace sweeps when pending rows exist.
const GRACE_SWEEP_STEP: Duration = Duration::from_millis(DEFAULT_DISCONNECT_GRACE_MS / 2);
/// Independent budget granted to each disconnect-grace sweep.
const GRACE_SWEEP_TIMEOUT: Duration = Duration::from_millis(5_000);

/// Borrowed lease plane of one engine authentication adapter.
pub trait LeaseAuth {
  /// Number of quota scopes currently holding at least one connection.
  fn lease_cnt(&self) -> usize;

  /// Number of scopes currently waiting for a disconnect-grace release.
  fn pending_grace_cnt(&self) -> usize;

  /// Releases every idle slice whose disconnect grace has elapsed.
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = OrgResult<usize>>;

  /// Stops the lease plane and returns every held durable slice immediately.
  fn stop_leases(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = OrgResult<usize>>;
}

/// Projects one engine authentication adapter onto its shared org plane.
trait LeasePlane {
  /// Org-plane loader bound to the engine control store.
  type Loader: OrgLoader;
  /// Org-plane connection-lease store.
  type Store: ConnLeaseStore;

  /// Shared lease plane of this adapter.
  fn lease_plane(&self) -> &OrgPlane<Self::Loader, Self::Store>;
}

impl<A: LeasePlane> LeaseAuth for A {
  fn lease_cnt(&self) -> usize {
    self.lease_plane().active_lease_cnt()
  }

  fn pending_grace_cnt(&self) -> usize {
    self.lease_plane().pending_grace_cnt()
  }

  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = OrgResult<usize>> {
    self.lease_plane().flush_disconnect_grace(budget, abort)
  }

  fn stop_leases(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = OrgResult<usize>> {
    self.lease_plane().stop(budget, abort)
  }
}

/// Sweeps expired disconnect-grace rows until `stop` latches.
///
/// Active connections whose slices are heartbeat-bound never arm a timer here;
/// the task sleeps only while disconnected scopes are waiting to be flushed.
pub fn spawn_lease_renew_task<A: LeaseAuth + 'static>(
  auth: Rc<A>,
  engine: &'static str,
  stop: &Shutdown,
) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let sweep_stop = stop.clone();
  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut tap: Option<WakeTap> = None;
    loop {
      let pending = auth.pending_grace_cnt() > 0;
      let mut remain_pending = pending;
      if pending {
        let budget = TimeoutBudget::new(Some(Instant::now() + GRACE_SWEEP_TIMEOUT), None, None);
        if let Err(err) = auth.flush_grace(budget, &abort_tok).await {
          log::debug!("anydbd: {engine} disconnect grace flush failed: {err}");
        }
        remain_pending = auth.pending_grace_cnt() > 0;
      }
      let active_conn = auth.lease_cnt() > 0;
      let stop_hit = if remain_pending || active_conn {
        tap = None;
        matches!(
          select(sweep_stop.wait(), sleep(GRACE_SWEEP_STEP)).await,
          Either::Left(())
        )
      } else {
        let idle_tap = tap.get_or_insert_with(WakeTap::register);
        matches!(
          select(sweep_stop.wait(), idle_tap.wait()).await,
          Either::Left(())
        )
      };
      if stop_hit {
        abort_src.abort();
        break;
      }
    }
  }) {
    log::debug!("anydbd: failed to spawn {engine} lease sweep task: {err}");
  }
}

impl<B: KvStore + Clone + 'static> LeasePlane for PgOrgAuth<B> {
  type Loader = EmbedOrgStore<B>;
  type Store = EmbedOrgStore<B>;

  #[inline]
  fn lease_plane(&self) -> &OrgPlane<Self::Loader, Self::Store> {
    self.plane()
  }
}
