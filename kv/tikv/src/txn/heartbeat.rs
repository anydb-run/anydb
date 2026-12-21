//! Lock-lease heartbeat registration and transaction cleanup on drop.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::BACKGROUND_GROUP;
use hio::try_spawn_local_in;

use super::{TiKvTxn, hub::HeartbeatLease};
use crate::backend::{KvClient, RollbackReq};

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Registers the lease with the per-core heartbeat hub when it is not live.
  ///
  /// The cached hub handle is only a cache: the hub may have removed the entry
  /// after `TxnNotFound` or too many transient failures, so a later lock or
  /// flush must re-register instead of treating the stale handle as proof that
  /// the lease is still being renewed.
  pub(super) fn start_heartbeat(&mut self) {
    if self.state.primary.is_none() {
      return;
    }
    let start_ts = self.state.start_ts;
    if self
      .heartbeat
      .as_ref()
      .is_some_and(|hub| hub.contains(start_ts))
    {
      return;
    }
    let Some(hub) = self.client.heartbeat_hub() else {
      // A backend without a hub has no cross-transaction lease to renew.
      return;
    };
    let registered = hub.register(HeartbeatLease {
      primary_cell: self.primary_cell.clone(),
      start_ts: self.state.start_ts,
      ttl_ms: self.state.lock_ttl_ms,
      txn_deadline: Rc::clone(&self.txn_deadline_cell),
      request_source: self.request_source.clone(),
      // Renewals measure the lease from the transaction start, matching
      // TiKV's `lock.ts.physical() + lock.ttl` expiry check.
      started: self.state.started_at,
    });
    if registered.is_ok() {
      self.heartbeat = Some(hub);
    }
    // A failed start means no executor was entered on this core; leaving the
    // lease unregistered lets the next lock or flush retry the driver start.
  }

  /// Removes the lease from the heartbeat hub.
  pub(super) fn stop_heartbeat(&mut self) {
    if let Some(hub) = self.heartbeat.take() {
      hub.unregister(self.state.start_ts);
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
    if !self.state.is_active() {
      return;
    }
    let written_li = self.written_key_li();
    let lock_li = self.read_only_lock_li(None);
    if lock_li.is_empty() && written_li.is_empty() {
      return;
    }
    let client = self.client.clone();
    let start_ts = self.state.start_ts;
    let for_update_ts = self.state.for_update_ts;
    let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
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
    if spawned.is_err() {
      // Without a running executor no cleanup task can be scheduled on this
      // core; the lease expires and TiKV's resolver reclaims the locks.
    }
  }
}
