//! Gated quota store used by the deterministic lease race tests.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{NodeId, TimeoutBudget};
use anydb_tenant::{ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, Error, LeaseReq};
use hio::sync::Notify;
use ihash::{HashMap, HashMapExt};

/// Call phase that one gated store can park for a deterministic race.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PausePhase {
  /// No call is parked.
  None,
  /// The next matching reservation parks before mutating state.
  Reserve,
  /// The next matching release parks before deleting its slice.
  Release,
}

/// Durable slice table of the gated quota store.
type SliceMap = HashMap<(ConnLeaseScope, NodeId), ConnLeaseSlice>;

/// Shared state of the gated quota store.
pub(crate) struct GateState {
  pub(crate) now_ms: Cell<u64>,
  pub(crate) release_cnt: Cell<u32>,
  pub(crate) release_done: Cell<bool>,
  pub(crate) entered: Notify,
  pub(crate) opened: Notify,
  slice: RefCell<SliceMap>,
  phase: Cell<PausePhase>,
  scope: Cell<Option<ConnLeaseScope>>,
}

impl GateState {
  /// Creates a store with an empty slice table at logical time zero.
  pub(crate) fn new() -> Rc<Self> {
    Rc::new(Self {
      now_ms: Cell::new(0),
      release_cnt: Cell::new(0),
      release_done: Cell::new(false),
      slice: RefCell::new(HashMap::new()),
      phase: Cell::new(PausePhase::None),
      scope: Cell::new(None),
      entered: Notify::new(),
      opened: Notify::new(),
    })
  }

  /// Parks the next matching call of `phase` on `scope`.
  pub(crate) fn pause_on(&self, phase: PausePhase, scope: ConnLeaseScope) {
    self.phase.set(phase);
    self.scope.set(Some(scope));
  }

  /// Resident slice of one node inside one scope.
  pub(crate) fn slice_of(&self, scope: ConnLeaseScope, node_id: NodeId) -> Option<ConnLeaseSlice> {
    self.slice.borrow().get(&(scope, node_id)).copied()
  }

  async fn park(&self, phase: PausePhase, scope: ConnLeaseScope) {
    if self.phase.get() != phase || self.scope.get() != Some(scope) {
      return;
    }
    self.entered.notify_one();
    self.opened.notified().await;
  }
}

/// Quota store whose matching reserve or release call can be parked.
pub(crate) struct GateStore {
  state: Rc<GateState>,
}

impl GateStore {
  /// Binds the store to shared gate state.
  pub(crate) fn new(state: Rc<GateState>) -> Self {
    Self { state }
  }
}

impl ConnLeaseStore for GateStore {
  async fn now_ms(&self) -> Result<u64, Error> {
    Ok(self.state.now_ms.get())
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>, Error> {
    self.state.park(PausePhase::Reserve, req.scope).await;
    if req.ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let now_ms = self.state.now_ms.get();
    let mut slice = self.state.slice.borrow_mut();
    let mut other_live_sum = 0_u32;
    let mut base = 0_u32;
    for ((scope, node_id), current) in slice.iter() {
      if *scope != req.scope || !current.is_live(now_ms) {
        continue;
      }
      if *node_id == req.node_id {
        if current.owner_id == req.owner_id {
          base = current.granted;
        }
        continue;
      }
      other_live_sum = other_live_sum.saturating_add(current.granted);
    }
    let available = req.global_cap.saturating_sub(other_live_sum);
    let want = base.saturating_add(req.max_granted.max(req.min_granted));
    let granted = want.min(available);
    if granted < req.min_granted {
      return Ok(None);
    }
    let fresh = ConnLeaseSlice {
      scope: req.scope,
      node_id: req.node_id,
      owner_id: req.owner_id,
      granted,
      expires_at_ms: now_ms.saturating_add(req.ttl_ms),
    };
    slice.insert((req.scope, req.node_id), fresh);
    Ok(Some(fresh))
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice, Error> {
    if ttl_ms == 0 {
      return Err(Error::InvalidLeaseTtl);
    }
    let now_ms = self.state.now_ms.get();
    let mut map = self.state.slice.borrow_mut();
    let key = (slice.scope, slice.node_id);
    let Some(current) = map.get(&key).copied() else {
      return Err(Error::LeaseLost);
    };
    if current != *slice || !current.is_live(now_ms) {
      return Err(Error::LeaseLost);
    }
    let renewed = ConnLeaseSlice {
      expires_at_ms: now_ms.saturating_add(ttl_ms),
      ..current
    };
    map.insert(key, renewed);
    Ok(renewed)
  }

  async fn release_slice(
    &self,
    slice: &ConnLeaseSlice,
    _budget: TimeoutBudget,
  ) -> Result<(), Error> {
    self.state.release_cnt.set(self.state.release_cnt.get() + 1);
    self.state.park(PausePhase::Release, slice.scope).await;
    let mut map = self.state.slice.borrow_mut();
    let key = (slice.scope, slice.node_id);
    let Some(current) = map.get(&key).copied() else {
      return Err(Error::LeaseLost);
    };
    if current != *slice {
      return Err(Error::LeaseLost);
    }
    map.remove(&key);
    self.state.release_done.set(true);
    Ok(())
  }

  async fn sweep_expired_slice(
    &self,
    scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32, Error> {
    let now_ms = self.state.now_ms.get();
    let mut map = self.state.slice.borrow_mut();
    let expired_li: Vec<(ConnLeaseScope, NodeId)> = map
      .iter()
      .filter(|((row_scope, _), slice)| *row_scope == scope && !slice.is_live(now_ms))
      .map(|(key, _)| *key)
      .collect();
    let count = u32::try_from(expired_li.len()).unwrap_or(u32::MAX);
    for key in expired_li {
      map.remove(&key);
    }
    Ok(count)
  }
}
