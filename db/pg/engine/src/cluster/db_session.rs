//! Local and sibling-core database session counting and forced termination.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_catalog::CancelReason;
use anydb_kv::KvClient;
use hio::{
  chan::{MAsyncRx, mpmc},
  time::timeout,
};

use crate::engine::EngineCtx;

/// Reply channel returned when broadcasting a database-session query or kill to sibling cores.
pub type PeerDbReplyRx = MAsyncRx<mpmc::Ring<usize>>;

/// Callback counting or terminating parked idle sessions of one database on this core.
pub type IdleDbHookFn = Rc<dyn Fn(TenantId, DatabaseId, IdleDbAction) -> usize>;

/// Callback broadcasting one database-session count/terminate request to sibling worker cores.
///
/// Returns `(expected_reply_cnt, reply_rx)` when sibling workers exist.
pub type PeerDbHookFn =
  Rc<dyn Fn(TenantId, DatabaseId, IdleDbAction) -> Option<(usize, PeerDbReplyRx)>>;

/// Action requested against active and parked connections of one database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdleDbAction {
  /// Count active and parked idle sessions attached to `(tenant_id, db_id)`.
  Count,
  /// Abort and wake active and parked idle sessions attached to `(tenant_id, db_id)`.
  Terminate,
}

impl<B: KvClient> EngineCtx<B> {
  /// Registers the wire server's parked idle-database callback on this core.
  pub fn set_local_idle_db_hook(&self, hook: IdleDbHookFn) {
    *self.local_idle_db_hook.borrow_mut() = Some(hook);
  }

  /// Registers the multi-core peer-worker broadcast callback on this core.
  pub fn set_peer_db_hook(&self, hook: PeerDbHookFn) {
    *self.peer_db_hook.borrow_mut() = Some(hook);
  }

  /// Counts parked idle sessions attached to `(tenant_id, db_id)` on this core.
  pub(crate) fn local_idle_db_session_cnt(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let hook = self.local_idle_db_hook.borrow().clone();
    hook.map_or(0, |hook| hook(tenant_id, db_id, IdleDbAction::Count))
  }

  /// Terminates parked idle sessions attached to `(tenant_id, db_id)` on this core.
  pub(crate) fn terminate_local_idle_db_sessions(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> usize {
    let hook = self.local_idle_db_hook.borrow().clone();
    hook.map_or(0, |hook| hook(tenant_id, db_id, IdleDbAction::Terminate))
  }

  /// Counts both active and parked local sessions attached to `(tenant_id, db_id)`.
  pub fn local_db_session_cnt(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let active = self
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
      .activity_map
      .borrow()
      .iter()
      .filter(|(_, activity)| activity.tenant_id == tenant_id && activity.db_id == db_id)
      .map(|(pid, _)| *pid)
      .collect();
    let mut signaled = 0_usize;
    for pid in local_pid_li {
      if let Ok(raw) = i32::try_from(pid)
        && self.cancel_backend_with(raw, CancelReason::Terminate)
      {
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
    let hook = self.peer_db_hook.borrow().clone()?;
    hook(tenant_id, db_id, action)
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
