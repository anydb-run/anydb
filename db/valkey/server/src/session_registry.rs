//! Per-core registry of active Valkey sessions and their kill handles.

use core::cell::{Cell, RefCell};
use std::collections::VecDeque;

use anydb_base::{TenantId, Tso};
use hio::{
  select,
  sync::{AbortSource, AbortToken},
};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::session::ValkeySession;

/// Number of broadcast kill signals one core remembers as already applied.
const KILL_SIGNAL_SEEN_MAX: usize = 256;

/// Live connection identity and kill handle tracked per worker core.
pub(crate) struct ActiveSession {
  pub(crate) tenant_id: TenantId,
  pub(crate) tenant_name: LocalHipStr<'static>,
  pub(crate) user: LocalHipStr<'static>,
  /// Snapshot TSO of the ACL scan that produced this session's policy.
  pub(crate) acl_sync_tso: Tso,
  pub(crate) abort: AbortSource,
}

/// Per-core active session registry used by `CLIENT KILL`.
///
/// The table also owns the connection sequence of its reactor. Every listener
/// sharing one table (plaintext and TLS of the same core) allocates from the
/// same sequence, so their wire `client_id` values never collide.
#[derive(Default)]
pub struct ActiveSessionTable {
  session: RefCell<HashMap<u64, ActiveSession>>,
  seq: Cell<u64>,
  /// Origin identifiers of broadcast kills already applied by this core.
  ///
  /// A reconnected CDC feed may redeliver an old row; replaying it after a new
  /// login of the same user would tear down a session the operator never
  /// targeted, so the origin is remembered for a bounded window. The queue
  /// evicts from the front in constant time instead of shifting the tail.
  kill_seen: RefCell<VecDeque<[u8; 16]>>,
}

impl ActiveSessionTable {
  /// Creates an empty session registry.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates the next strictly increasing connection sequence of this core.
  ///
  /// The counter starts at one, so zero stays reserved as the invalid wire id.
  #[inline]
  pub fn next_seq(&self) -> u64 {
    let seq = self.seq.get().wrapping_add(1).max(1);
    self.seq.set(seq);
    seq
  }

  /// Registers one active connection's kill handle.
  pub(crate) fn register(&self, session: &ValkeySession, abort: AbortSource) {
    let (tenant_name, user) = active_identity(session);
    self.session.borrow_mut().insert(
      session.client_id,
      ActiveSession {
        tenant_id: session.tenant_id(),
        tenant_name,
        user,
        acl_sync_tso: active_acl_sync_tso(session),
        abort,
      },
    );
  }

  /// Refreshes tracked tenant/user metadata after `AUTH` or `HELLO AUTH`.
  pub(crate) fn sync(&self, session: &ValkeySession) {
    if let Some(entry) = self.session.borrow_mut().get_mut(&session.client_id) {
      let (tenant_name, user) = active_identity(session);
      entry.tenant_id = session.tenant_id();
      entry.tenant_name = tenant_name;
      entry.user = user;
      entry.acl_sync_tso = active_acl_sync_tso(session);
    }
  }

  /// Removes one closed or parked connection from active tracking.
  pub(crate) fn remove(&self, client_id: u64) {
    self.session.borrow_mut().remove(&client_id);
  }

  /// Kills one active connection by wire `client_id` inside `tenant_id`.
  ///
  /// The tenant must match the registered session, so a forged or colliding
  /// identifier from another tenant can never abort this connection even if it
  /// reaches the owning core.
  pub(crate) fn kill_by_id(&self, tenant_id: TenantId, client_id: u64) -> u64 {
    let mut map = self.session.borrow_mut();
    let matches = map
      .get(&client_id)
      .is_some_and(|entry| entry.tenant_id == tenant_id);
    if !matches {
      return 0;
    }
    if let Some(entry) = map.remove(&client_id) {
      entry.abort.abort();
      1
    } else {
      0
    }
  }

  /// Kills every active connection in `tenant_name` authenticated as `user`.
  pub(crate) fn kill_by_user(
    &self,
    tenant_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.tenant_name.as_str() == tenant_name
        && entry.user.as_str() == user
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Kills every active connection of `tenant_id` authenticated as `user`.
  pub(crate) fn kill_user_in_tenant(
    &self,
    tenant_id: TenantId,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id && entry.tenant_id == tenant_id && entry.user.as_str() == user {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Applies one broadcast user kill exactly once per origin signal.
  pub(crate) fn kill_user_once(
    &self,
    origin: [u8; 16],
    tenant_id: TenantId,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    {
      let mut seen = self.kill_seen.borrow_mut();
      if seen.contains(&origin) {
        return 0;
      }
      if seen.len() >= KILL_SIGNAL_SEEN_MAX {
        seen.pop_front();
      }
      seen.push_back(origin);
    }
    self.kill_user_in_tenant(tenant_id, user, skip_client_id)
  }

  /// Kills the active connections of one tenant whose ACL snapshot predates
  /// `commit_tso`.
  ///
  /// A session that synced its ACL after the commit already carries the new
  /// document, so an in-flight CDC notification for that commit must not
  /// disconnect it.
  pub(crate) fn kill_stale_user_in_tenant(
    &self,
    tenant_id: TenantId,
    user: &str,
    commit_tso: Tso,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.tenant_id == tenant_id
        && entry.user.as_str() == user
        && entry.acl_sync_tso < commit_tso
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Number of live connections tracked on this core.
  #[must_use]
  pub fn len(&self) -> usize {
    self.session.borrow().len()
  }

  /// Whether no connection is tracked on this core.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.session.borrow().is_empty()
  }
}

/// Resolves whenever either listener shutdown or session kill triggers.
pub(crate) async fn await_either_abort(abort: &AbortToken, kill: &AbortToken) {
  let _ = select(abort.aborted(), kill.aborted()).await;
}

/// ACL watermark of one session, zero before its identity tenant synced.
fn active_acl_sync_tso(session: &ValkeySession) -> Tso {
  let tenant_id = session.tenant_id();
  session
    .acl_sync
    .watermark
    .filter(|(synced_tenant, _)| *synced_tenant == tenant_id)
    .map_or(Tso::ZERO, |(_, tso)| tso)
}

fn active_identity(session: &ValkeySession) -> (LocalHipStr<'static>, LocalHipStr<'static>) {
  match &session.identity {
    Some(id) => (id.tenant_name.clone(), id.role_name.clone()),
    None => (LocalHipStr::from(""), LocalHipStr::from("")),
  }
}
