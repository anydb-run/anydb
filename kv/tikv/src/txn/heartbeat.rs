//! Lock-lease heartbeat and transaction cleanup on drop.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use hio::{Either, sync::AbortSource, time, try_spawn_local_in};

use super::TiKvTxn;
use crate::{
  backend::{HeartbeatReq, KvClient, RollbackReq},
  error::KvError,
};

/// Consecutive transient failures a heartbeat tolerates before it stops.
const MAX_HEARTBEAT_RETRY: u32 = 8;

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Spawns the lease renewal task once.
  pub(super) fn start_heartbeat(&mut self) {
    if self.heartbeat.is_some() || self.state.primary.is_none() {
      return;
    }
    let source = AbortSource::new();
    let token = source.token();
    let client = self.client.clone();
    let start_ts = self.state.start_ts;
    let ttl = self.state.lock_ttl_ms;
    // Renew locks up to the transaction deadline; single-statement or lock-wait
    // deadlines must never terminate the transaction's lease heartbeat early.
    let budget = TimeoutBudget::new(None, self.budget.txn_deadline, None);
    let period = Duration::from_millis((ttl / 3).max(1));
    let started = Instant::now();
    // The primary can change when a subtransaction releases its first lock, so
    // the task reads the current key on every tick instead of pinning a stale
    // one at spawn time.
    let primary_cell = Rc::clone(&self.primary_cell);
    let request_source = self.request_source.clone();
    if try_spawn_local_in(OLTP_GROUP, async move {
      let mut interval = time::interval(period);
      let mut retry = 0_u32;
      loop {
        match hio::select(token.aborted(), interval.tick()).await {
          Either::Left(_) => return,
          Either::Right(_) => {
            let Some(primary) = primary_cell.borrow().clone() else {
              // A subtransaction may release the last lock before a later one
              // is acquired; keep the task alive until the transaction ends.
              retry = 0;
              continue;
            };
            // TiKV renews `max(lock.ttl, advise_lock_ttl)` from now. Sending the
            // total age plus the configured lease keeps a long transaction
            // alive without letting its remaining lease shrink every tick.
            let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            let req = HeartbeatReq {
              primary,
              start_ts,
              ttl: ttl.saturating_add(elapsed_ms),
              budget,
              now: Instant::now(),
              request_source: request_source.clone(),
            };
            match client.heartbeat(req).await {
              Ok(_) => retry = 0,
              Err(err) if heartbeat_transient(&err) => {
                retry = retry.saturating_add(1);
                if retry > MAX_HEARTBEAT_RETRY {
                  return;
                }
              }
              Err(_) => return,
            }
          }
        }
      }
    })
    .is_err()
    {
      return;
    }
    self.heartbeat = Some(source);
  }

  /// Stops the lease renewal task.
  pub(super) fn stop_heartbeat(&mut self) {
    if let Some(source) = self.heartbeat.take() {
      source.abort();
    }
  }
}

impl<C: KvClient + Clone + 'static> Drop for TiKvTxn<C> {
  fn drop(&mut self) {
    self.stop_heartbeat();
    // A chunk still in flight must not land after the rollback below.
    self.abort_flush();
    // A commit that was issued may already have landed even when this future is
    // cancelled before it observes the reply. Rolling back a secondary here
    // would break 2PC atomicity, so an attempted or undetermined commit is left
    // for the lock resolver to settle from the primary.
    if self.state.commit_undetermined || self.state.commit_attempted || !self.state.is_active() {
      return;
    }
    let written_li = self.written_key_li();
    let lock_li = self.read_only_lock_li(&written_li);
    if lock_li.is_empty() && written_li.is_empty() {
      return;
    }
    let client = self.client.clone();
    let start_ts = self.state.start_ts;
    let for_update_ts = self.state.for_update_ts;
    let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
      // Read-only pessimistic locks are released in place, while written keys
      // still need a rollback tombstone to protect `RcCheckTs` readers.
      if !lock_li.is_empty() {
        let _ = client
          .pessimistic_rollback(RollbackReq {
            key_li: lock_li,
            start_ts,
            for_update_ts,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await;
      }
      if !written_li.is_empty() {
        let _ = client
          .rollback(RollbackReq {
            key_li: written_li,
            start_ts,
            for_update_ts,
            budget: TimeoutBudget::empty(),
            now: Instant::now(),
          })
          .await;
      }
    });
  }
}

/// Whether a heartbeat failure is worth retrying.
fn heartbeat_transient(err: &KvError) -> bool {
  matches!(
    err,
    KvError::RegionError(_) | KvError::DataNotReady | KvError::Grpc(_) | KvError::Flow(_)
  )
}
