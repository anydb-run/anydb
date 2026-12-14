//! Local and sibling-core database session counting and forced termination.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_catalog::CancelReason;
use anydb_kv::KvClient;
use anydb_net::CancelRegistry;
use anydb_pg_server::{IdleCancelMap, IdleSweepSlot};
use hio::{
  chan::{MAsyncRx, MAsyncTx, mpmc},
  time::timeout,
};

use crate::engine::EngineCtx;

/// Reply channel returned when broadcasting a database-session query or kill to sibling cores.
pub type PeerDbReplyRx = MAsyncRx<mpmc::Ring<usize>>;

/// One cross-core database-session request addressed to a sibling worker core.
pub struct PeerDbReq {
  /// Tenant whose database sessions are counted or terminated.
  pub tenant_id: TenantId,
  /// Database whose sessions are counted or terminated.
  pub db_id: DatabaseId,
  /// Count or terminate request.
  pub action: IdleDbAction,
  /// Reply channel the sibling core answers on.
  pub reply: MAsyncTx<mpmc::Ring<usize>>,
}

/// Action requested against active and parked connections of one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleDbAction {
  /// Count active and parked idle sessions attached to `(tenant_id, db_id)`.
  Count,
  /// Abort and wake active and parked idle sessions attached to `(tenant_id, db_id)`.
  Terminate,
}

/// Wire cancel state of one worker core, shared by every listener it binds.
///
/// The hook is a concrete value instead of a boxed closure: the engine holds it
/// behind a plain map, so a cancel signal reaches the registry and the parked
/// connections with no virtual dispatch on the delivery path.
#[derive(Clone)]
pub struct LocalAbortHook {
  /// Active session registrations of the worker core.
  registry: CancelRegistry,
  /// Cancel entries of the worker core's parked connections.
  idle_cancel: IdleCancelMap,
  /// Wakers scheduling an immediate sweep of the parked connections.
  idle_sweep: IdleSweepSlot,
}

impl LocalAbortHook {
  /// Builds the hook over the wire listener state of one worker core.
  #[must_use]
  pub fn new(
    registry: CancelRegistry,
    idle_cancel: IdleCancelMap,
    idle_sweep: IdleSweepSlot,
  ) -> Self {
    Self {
      registry,
      idle_cancel,
      idle_sweep,
    }
  }

  /// Aborts one local wire session or parked connection.
  ///
  /// A plain cancel never closes a parked connection: the parked session sits at
  /// `ReadyForQuery('I')` with no running statement, so PostgreSQL only clears
  /// it. A terminate aborts the parked source and wakes the idle sweep so the
  /// connection is rehydrated and closed immediately instead of on the next
  /// periodic pass.
  fn abort(&self, pid: u32, reason: CancelReason) -> bool {
    let mut hit = self.registry.abort(pid);
    if let Some(entry) = self.idle_cancel.borrow().get(&pid) {
      hit = true;
      if reason == CancelReason::Terminate {
        entry.source.abort();
        self.idle_sweep.wake_all();
      }
    }
    hit
  }

  /// Aborts every active session of the worker core.
  ///
  /// A node-wide terminate also aborts every parked connection; a node-wide
  /// cancel only interrupts the statements that are actually running.
  fn abort_all(&self, reason: CancelReason) {
    self.registry.abort_all();
    if reason != CancelReason::Terminate {
      return;
    }
    let mut aborted = false;
    for entry in self.idle_cancel.borrow().values() {
      entry.source.abort();
      aborted = true;
    }
    if aborted {
      self.idle_sweep.wake_all();
    }
  }

  /// Appends the `(pid, tenant, database)` of every parked session.
  fn parked_session_li(&self, out: &mut Vec<(u32, TenantId, DatabaseId)>) {
    for (pid, entry) in self.idle_cancel.borrow().iter() {
      out.push((*pid, entry.tenant_id, entry.db_id));
    }
  }

  /// Counts or terminates the parked sessions attached to one database.
  fn idle_db_session(&self, tenant_id: TenantId, db_id: DatabaseId, action: IdleDbAction) -> usize {
    let map = self.idle_cancel.borrow();
    let mut cnt = 0_usize;
    for entry in map.values() {
      if entry.tenant_id != tenant_id || entry.db_id != db_id {
        continue;
      }
      cnt += 1;
      if action == IdleDbAction::Terminate {
        entry.source.abort();
      }
    }
    drop(map);
    if action == IdleDbAction::Terminate && cnt > 0 {
      self.idle_sweep.wake_all();
    }
    cnt
  }
}

/// Cross-core database-session bus of one worker core.
///
/// The registered transmitters are concrete channel handles, so the engine
/// broadcasts a count or terminate request without a boxed callback and a later
/// worker registration never overwrites an earlier one.
#[derive(Clone)]
pub struct PeerDbHook {
  /// Transmitters of the sibling worker cores.
  tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>,
}

impl PeerDbHook {
  /// Builds the bus over the sibling worker transmitters.
  #[must_use]
  pub fn new(tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>) -> Self {
    Self { tx_li }
  }

  /// Broadcasts one request, returning the expected reply count and receiver.
  fn request(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    action: IdleDbAction,
  ) -> Option<(usize, PeerDbReplyRx)> {
    if self.tx_li.is_empty() {
      return None;
    }
    let (reply_tx, reply_rx) = mpmc::bounded_async::<usize>(self.tx_li.len());
    let mut sent = 0_usize;
    for tx in &self.tx_li {
      let req = PeerDbReq {
        tenant_id,
        db_id,
        action,
        reply: reply_tx.clone(),
      };
      if tx.try_send(req).is_ok() {
        sent += 1;
      }
    }
    (sent > 0).then_some((sent, reply_rx))
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Registers the wire listener state of one worker core.
  ///
  /// Entries are keyed by worker, so a second worker sharing this engine adds
  /// its own hook instead of replacing the first one.
  pub fn register_local_abort_hook(&self, worker: usize, hook: LocalAbortHook) {
    self
      .cluster
      .local_abort_hook
      .borrow_mut()
      .insert(worker, hook);
  }

  /// Registers the multi-core peer-worker broadcast bus on this core.
  pub fn set_peer_db_hook(&self, hook: PeerDbHook) {
    *self.cluster.peer_db_hook.borrow_mut() = Some(hook);
  }

  /// Aborts one local wire session or parked connection of every worker core.
  pub(crate) fn abort_local_pid(&self, pid: u32, reason: CancelReason) -> bool {
    let mut hit = false;
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hit |= hook.abort(pid, reason);
    }
    hit
  }

  /// Aborts every local wire session of every worker core.
  pub(crate) fn abort_local_all(&self, reason: CancelReason) {
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hook.abort_all(reason);
    }
  }

  /// Collects the `(pid, tenant, database)` of every parked session.
  ///
  /// A dehydrated wire backend still owns a connection slot and a tenant
  /// quota, so it must stay visible to `pg_stat_activity` and to the
  /// superuser-only cancel/terminate path that validates the target there.
  pub(crate) fn parked_session_li(&self) -> Vec<(u32, TenantId, DatabaseId)> {
    let mut out = Vec::new();
    for hook in self.cluster.local_abort_hook.borrow().values() {
      hook.parked_session_li(&mut out);
    }
    out
  }

  /// Counts parked idle sessions attached to `(tenant_id, db_id)` on this core.
  pub(crate) fn local_idle_db_session_cnt(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_db_session(tenant_id, db_id, IdleDbAction::Count))
      .sum()
  }

  /// Terminates parked idle sessions attached to `(tenant_id, db_id)` on this core.
  pub(crate) fn terminate_local_idle_db_sessions(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> usize {
    self
      .cluster
      .local_abort_hook
      .borrow()
      .values()
      .map(|hook| hook.idle_db_session(tenant_id, db_id, IdleDbAction::Terminate))
      .sum()
  }

  /// Counts both active and parked local sessions attached to `(tenant_id, db_id)`.
  pub fn local_db_session_cnt(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let active = self
      .cluster
      .activity_map
      .borrow()
      .values()
      .filter(|activity| activity.tenant_id == tenant_id && activity.db_id == db_id)
      .count();
    active + self.local_idle_db_session_cnt(tenant_id, db_id)
  }

  /// Terminates every active and parked local session attached to `(tenant_id, db_id)`.
  pub fn terminate_local_db_sessions(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let local_pid_li: Vec<u32> = self
      .cluster
      .activity_map
      .borrow()
      .iter()
      .filter(|(_, activity)| activity.tenant_id == tenant_id && activity.db_id == db_id)
      .map(|(pid, _)| *pid)
      .collect();
    let mut signaled = 0_usize;
    for pid in local_pid_li {
      if self.cancel_backend_with(pid, CancelReason::Terminate) {
        signaled += 1;
      }
    }
    signaled + self.terminate_local_idle_db_sessions(tenant_id, db_id)
  }

  /// Sums active and parked sessions on sibling worker cores of this node.
  pub(crate) async fn peer_db_session_cnt(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> usize {
    let Some((expected, rx)) = self.invoke_peer_db(tenant_id, db_id, IdleDbAction::Count) else {
      return 0;
    };
    let mut total = 0_usize;
    let deadline = peer_wait_deadline(budget, Duration::from_millis(50));
    for _ in 0..expected {
      let Some(remain) = deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      match timeout(remain, rx.recv()).await {
        Ok(Ok(cnt)) => total = total.saturating_add(cnt),
        Ok(Err(_)) | Err(_) => break,
      }
    }
    total
  }

  /// Terminates and briefly drains database sessions across sibling worker cores of this node.
  pub(crate) async fn terminate_peer_db_sessions(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) {
    let Some((expected, rx)) = self.invoke_peer_db(tenant_id, db_id, IdleDbAction::Terminate)
    else {
      return;
    };
    let deadline = peer_wait_deadline(budget, Duration::from_millis(150));
    for _ in 0..expected {
      let Some(remain) = deadline.checked_duration_since(Instant::now()) else {
        break;
      };
      match timeout(remain, rx.recv()).await {
        Ok(Ok(_)) => {}
        Ok(Err(_)) | Err(_) => break,
      }
    }
  }

  fn invoke_peer_db(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    action: IdleDbAction,
  ) -> Option<(usize, PeerDbReplyRx)> {
    let hook = self.cluster.peer_db_hook.borrow();
    hook
      .as_ref()
      .and_then(|hook| hook.request(tenant_id, db_id, action))
  }
}

fn peer_wait_deadline(budget: TimeoutBudget, cap: Duration) -> Instant {
  let now = Instant::now();
  let dur = match budget.remaining_dur(now) {
    Some(rem) => rem.min(cap),
    None => cap,
  };
  now + dur
}
