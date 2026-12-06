//! Single-node connection-quota store with a deterministic logical clock.
//!
//! [`LocalLeaseStore`] mirrors every durable-store rule, including expiry and
//! owner fencing, but never reads the local wall clock. Tests advance
//! [`LocalLeaseStore::set_now_ms`]; the single-node [`crate::TenantPlane::local`]
//! plane uses it without any durable slice.

use core::cell::{Cell, RefCell};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use ihash::HashMap;

use crate::{
  error::{Error, Result},
  key::ConnLeaseScope,
  model::ConnLeaseSlice,
  tikv::{ConnLeaseStore, LeaseReq},
};

/// Local state of one [`LocalLeaseStore`].
#[derive(Default)]
struct LocalState {
  slice: HashMap<(ConnLeaseScope, NodeId), ConnLeaseSlice>,
}

/// Single-node quota store with a deterministic logical TSO clock.
#[derive(Default)]
pub struct LocalLeaseStore {
  now_ms: Cell<u64>,
  state: RefCell<LocalState>,
}

impl LocalLeaseStore {
  /// Creates a store whose logical clock starts at zero.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets the logical PD TSO physical-millisecond clock.
  #[inline]
  pub fn set_now_ms(&self, now_ms: u64) {
    self.now_ms.set(now_ms);
  }
}

impl ConnLeaseStore for LocalLeaseStore {
  async fn now_ms(&self) -> Result<u64> {
    Ok(self.now_ms.get())
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>> {
    if req.ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let now_ms = self.now_ms.get();
    let mut state = self.state.borrow_mut();
    purge_expired(&mut state, req.scope, now_ms);
    let mut other_live_sum = 0_u32;
    let mut base = 0_u32;
    for ((scope, node_id), slice) in &state.slice {
      if *scope != req.scope || !slice.is_live(now_ms) {
        continue;
      }
      if *node_id == req.node_id {
        if slice.owner_id == req.owner_id {
          base = slice.granted;
        }
        continue;
      }
      other_live_sum = other_live_sum.saturating_add(slice.granted);
    }
    let available = req.global_cap.saturating_sub(other_live_sum);
    let want = base.saturating_add(req.max_granted.max(req.min_granted));
    let granted = want.min(available);
    if granted < req.min_granted {
      return Ok(None);
    }
    let slice = ConnLeaseSlice {
      scope: req.scope,
      node_id: req.node_id,
      owner_id: req.owner_id,
      granted,
      expires_at_ms: now_ms.saturating_add(req.ttl_ms),
    };
    state.slice.insert((req.scope, req.node_id), slice);
    Ok(Some(slice))
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice> {
    if ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let now_ms = self.now_ms.get();
    let mut state = self.state.borrow_mut();
    let key = (slice.scope, slice.node_id);
    let Some(current) = state.slice.get(&key).copied() else {
      return Err(Error::LeaseLost);
    };
    // An expired slice must re-run the cross-node fence instead of being
    // extended in place.
    if current.owner_id != slice.owner_id || !current.is_live(now_ms) {
      return Err(Error::LeaseLost);
    }
    let renewed = ConnLeaseSlice {
      expires_at_ms: now_ms.saturating_add(ttl_ms),
      ..current
    };
    state.slice.insert(key, renewed);
    Ok(renewed)
  }

  async fn release_slice(
    &self,
    scope: ConnLeaseScope,
    node_id: NodeId,
    owner_id: LeaseOwnerId,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let mut state = self.state.borrow_mut();
    let key = (scope, node_id);
    match state.slice.get(&key).copied() {
      None => Ok(()),
      Some(current) if current.owner_id == owner_id => {
        state.slice.remove(&key);
        Ok(())
      }
      Some(_) => Err(Error::LeaseLost),
    }
  }

  async fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32> {
    let now_ms = self.now_ms.get();
    let mut state = self.state.borrow_mut();
    let expired_li: Vec<(ConnLeaseScope, NodeId)> = state
      .slice
      .iter()
      .filter(|((row_scope, _), slice)| *row_scope == scope && !slice.is_live(now_ms))
      .map(|(key, _)| *key)
      .collect();
    let count = u32::try_from(expired_li.len()).unwrap_or(u32::MAX);
    for key in expired_li {
      state.slice.remove(&key);
    }
    Ok(count)
  }
}

/// Removes expired slices of one scope from local state.
fn purge_expired(state: &mut LocalState, scope: ConnLeaseScope, now_ms: u64) {
  let expired_li: Vec<(ConnLeaseScope, NodeId)> = state
    .slice
    .iter()
    .filter(|((row_scope, _), slice)| *row_scope == scope && !slice.is_live(now_ms))
    .map(|(key, _)| *key)
    .collect();
  for key in expired_li {
    state.slice.remove(&key);
  }
}
