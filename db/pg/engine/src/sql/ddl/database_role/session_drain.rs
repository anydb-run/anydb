//! Database session counting, termination signaling, and drain waits for `DROP DATABASE`.

use anydb_base::{DatabaseId, OrgId, now_instant};
use anydb_net::pid_is_broadcast;
use anydb_pg_sysview::{BackendSignal, BackendSignalKind};
use anydb_spi_kv::KvStore;
use hio_exec::{Either, select};

use super::super::prelude::*;

/// Upper bound of the wait for terminated local sessions to unregister.
const DB_SESSION_DRAIN_MS: u64 = 500;

/// Counts active and parked sessions on this core and sibling worker cores.
pub(super) async fn active_db_session_cnt<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> usize {
  engine.local_db_session_cnt(org_id, db_id)
    + engine.peer_db_session_cnt(org_id, db_id, budget).await
}

/// Delivers termination signals to local, sibling-core, and remote sessions of `db_id`.
pub(super) async fn terminate_db_session_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  engine.terminate_local_db_sessions(org_id, db_id);
  engine
    .terminate_peer_db_sessions(org_id, db_id, budget)
    .await;
  // The scoped view only returns real business sessions of `(org, db)`, so
  // a compute-node broadcast row can never be turned into a termination signal.
  let remote_li = engine.cluster_activity_li(org_id, db_id);
  let mut staged = false;
  for item in remote_li {
    let Ok(pid) = u32::try_from(item.pid) else {
      continue;
    };
    if item.org_id == org_id && item.db_id == db_id && pid != 0 && !pid_is_broadcast(pid) {
      engine.cluster.signal_li.borrow_mut().push(BackendSignal {
        org_id,
        db_id,
        pid: item.pid,
        kind: BackendSignalKind::Terminate,
      });
      staged = true;
    }
  }
  if staged && let Err(err) = engine.flush_cancel_signal_li(budget).await {
    // The drop already stopped every local session; a failed durable signal
    // only leaves remote peers to expire their rows with the shared TTL, so it
    // is reported instead of being silently discarded.
    log::warn!("anydb: failed to persist database termination signals: {err}");
  }
}

/// Briefly waits for terminated local sessions to disappear.
///
/// The wait is bounded by the statement budget and a short local cap, and wakes
/// as soon as a backend unregisters instead of polling a fixed retry count. A
/// session that cannot observe its abort token therefore never hangs the drop.
pub(super) async fn drain_db_session_li<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  org_id: OrgId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) {
  let cap = Duration::from_millis(DB_SESSION_DRAIN_MS);
  let deadline = match budget.remaining_dur_now() {
    Some(remaining) => now_instant() + remaining.min(cap),
    None => now_instant() + cap,
  };
  loop {
    if engine.local_db_session_cnt(org_id, db_id) == 0 {
      return;
    }
    let Some(remaining) = deadline.checked_duration_since(now_instant()) else {
      return;
    };
    if remaining.is_zero() {
      return;
    }
    match select(
      engine.cluster.session_drop_wake.notified(),
      sleep(remaining),
    )
    .await
    {
      Either::Left(()) => {}
      Either::Right(()) => return,
    }
  }
}
