//! Node-level connection-quota aggregation across worker cores.
//!
//! Instead of registering one `SYS_CONN_LEASE` slice per worker core (up to
//! 64x redundant rows and cross-core `fence_key` CAS contention), worker 0
//! hosts a single [`NodeLeaseHub`] keyed by the compute node's raw `NodeId`
//! and one process-wide `LeaseOwnerId`. Sibling cores attach a relay via
//! [`OrgPlane::set_lease_relay`] over `hio_chan`, drawing local credits from
//! the node pool in memory and hitting storage only for scale-up, cross-node
//! contention or final node-idle release.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{LeaseOwnerId, NodeId, TimeoutBudget};
use anydb_net::Shutdown;
use anydb_org::{
  ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, Error as OrgError, LeaseReq, OrgLoader, OrgPlane,
  Result as OrgResult,
};
use hio::{Either, JoinHandle, select, try_spawn_local_in};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_ctrl::{FlightLead, SingleFlight};
use hio_exec::{sleep, timeout};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::sched::BACKGROUND_GROUP;

/// Capacity of the cross-core node-lease request ring.
const NODE_LEASE_CHANNEL_CAP: usize = 1024;
/// Maximum concurrent storage slice releases during node shutdown.
const NODE_LEASE_RELEASE_CONCURRENCY: usize = 32;
/// Bounded wait granted to shutdown drains and per-item releases.
pub(crate) const NODE_LEASE_STOP_TIMEOUT: Duration = Duration::from_secs(5);
/// Sentinel TTL binding node-level slices directly to `SYS_NODE_LEASE`.
const HEARTBEAT_LEASE_TTL_MS: u64 = u64::MAX;

/// Cross-core request sent from one worker core to the node-level hub.
pub(crate) enum NodeLeaseMsg {
  /// Reserves or grows local credits for `core_id` on `req.scope`.
  Reserve {
    /// Requesting worker core index.
    core_id: u32,
    /// Requested quota reservation parameters.
    req: LeaseReq,
    /// Caller deadline for this reservation.
    budget: TimeoutBudget,
    /// One-shot reply channel returning the core's cumulative credit slice.
    reply: MAsyncTx<mpmc::One<OrgResult<Option<ConnLeaseSlice>>>>,
  },
  /// Returns credits previously held by `core_id` on `slice.scope`.
  Release {
    /// Releasing worker core index.
    core_id: u32,
    /// Slice carrying the core's released credit count.
    slice: ConnLeaseSlice,
    /// Independent deadline for this release.
    budget: TimeoutBudget,
    /// One-shot reply channel confirming the local or remote release.
    reply: MAsyncTx<mpmc::One<OrgResult<()>>>,
  },
  /// Marks `core_id` as fully drained after its [`OrgPlane::stop`] completed.
  WorkerStopped {
    /// Drained worker core index.
    core_id: u32,
    /// One-shot reply channel released once the hub flushes.
    reply: MAsyncTx<mpmc::One<()>>,
  },
}

/// Sender half of the cross-core node-lease bus.
pub(crate) type NodeLeaseTx = MAsyncTx<mpmc::Ring<NodeLeaseMsg>>;
/// Receiver half of the cross-core node-lease bus.
pub(crate) type NodeLeaseRx = MAsyncRx<mpmc::Ring<NodeLeaseMsg>>;

/// Creates the bounded cross-core channel feeding the node-level lease hub.
pub(crate) fn node_lease_bus() -> (NodeLeaseTx, NodeLeaseRx) {
  mpmc::bounded_async(NODE_LEASE_CHANNEL_CAP)
}

/// Installs the cross-core relay onto one worker core's [`OrgPlane`].
pub(crate) fn install_node_lease_relay<L: OrgLoader, S: ConnLeaseStore>(
  plane: &OrgPlane<L, S>,
  core_id: u32,
  tx: NodeLeaseTx,
) {
  let reserve_tx = tx.clone();
  let release_tx = tx;
  plane.set_lease_relay(
    move |req, budget| {
      let tx = reserve_tx.clone();
      Box::pin(async move {
        let (reply_tx, reply_rx) = mpmc::one_async();
        tx.send(NodeLeaseMsg::Reserve {
          core_id,
          req,
          budget,
          reply: reply_tx,
        })
        .await
        .map_err(|_| OrgError::LeaseLost)?;
        reply_rx.recv().await.map_err(|_| OrgError::LeaseLost)?
      })
    },
    move |slice, budget| {
      let tx = release_tx.clone();
      Box::pin(async move {
        let (reply_tx, reply_rx) = mpmc::one_async();
        tx.send(NodeLeaseMsg::Release {
          core_id,
          slice,
          budget,
          reply: reply_tx,
        })
        .await
        .map_err(|_| OrgError::LeaseLost)?;
        reply_rx.recv().await.map_err(|_| OrgError::LeaseLost)?
      })
    },
  );
}

/// Notifies the hub that `core_id` finished draining and awaits confirmation.
pub(crate) async fn notify_worker_stopped(core_id: u32, tx: &NodeLeaseTx) {
  let (reply_tx, reply_rx) = mpmc::one_async();
  if tx
    .send(NodeLeaseMsg::WorkerStopped {
      core_id,
      reply: reply_tx,
    })
    .await
    .is_err()
  {
    return;
  }
  let _ = timeout(NODE_LEASE_STOP_TIMEOUT, reply_rx.recv()).await;
}

/// Per-scope durable slice and per-core credit ledger held by the hub.
#[derive(Default)]
struct NodeScopeState {
  /// Single durable slice owned by this compute node.
  slice: Option<ConnLeaseSlice>,
  /// Cumulative credits currently assigned to each worker core.
  allocated: HashMap<u32, u32>,
  /// Sum of all entries in `allocated`.
  total_allocated: u32,
}

impl NodeScopeState {
  /// Unused credits already reserved by this node and ready for local dispatch.
  #[inline]
  fn unused(&self) -> u32 {
    self.slice.map_or(0, |slice| {
      slice.granted.saturating_sub(self.total_allocated)
    })
  }

  /// Grants `add` additional credits from the node pool to `core_id`.
  fn grant_to_core(
    &mut self,
    core_id: u32,
    add: u32,
    node_slice: ConnLeaseSlice,
  ) -> ConnLeaseSlice {
    let prev = self.allocated.get(&core_id).copied().unwrap_or(0);
    let next = prev.saturating_add(add);
    self.allocated.insert(core_id, next);
    self.total_allocated = self.total_allocated.saturating_add(add);
    ConnLeaseSlice {
      granted: next,
      ..node_slice
    }
  }

  /// Removes `core_id`'s credits from the node ledger.
  fn release_core(&mut self, core_id: u32) {
    if let Some(prev) = self.allocated.remove(&core_id) {
      self.total_allocated = self.total_allocated.saturating_sub(prev);
    }
  }
}

/// Fair local credit chunk sized so sibling cores share one storage batch.
#[inline]
fn credit_chunk(unused: u32, worker_cnt: usize, min_granted: u32, max_granted: u32) -> u32 {
  let share = unused / u32::try_from(worker_cnt.max(1)).unwrap_or(1);
  share
    .max(min_granted)
    .min(unused)
    .min(max_granted.max(min_granted))
}

/// Polls up to `limit` release futures concurrently with a sliding window.
async fn run_bounded<T, F, Fut>(
  item_li: Vec<T>,
  limit: usize,
  mut make: F,
) -> (usize, Option<OrgError>)
where
  F: FnMut(T) -> Fut,
  Fut: Future<Output = OrgResult<bool>>,
{
  let mut iter = item_li.into_iter();
  let cap = limit.max(1);
  let mut active_li: Vec<Pin<Box<Fut>>> = Vec::with_capacity(cap);
  let mut released = 0_usize;
  let mut failure: Option<OrgError> = None;
  for item in iter.by_ref().take(cap) {
    active_li.push(Box::pin(make(item)));
  }
  while !active_li.is_empty() {
    let done_li = poll_fn(|cx| {
      let mut out = Vec::new();
      let mut idx = 0_usize;
      while idx < active_li.len() {
        match active_li[idx].as_mut().poll(cx) {
          Poll::Ready(res) => {
            active_li.swap_remove(idx);
            out.push(res);
          }
          Poll::Pending => idx = idx.saturating_add(1),
        }
      }
      if out.is_empty() {
        Poll::Pending
      } else {
        Poll::Ready(out)
      }
    })
    .await;
    for res in done_li {
      match res {
        Ok(true) => released = released.saturating_add(1),
        Ok(false) => {}
        Err(err) => {
          failure.get_or_insert(err);
        }
      }
    }
    while active_li.len() < cap
      && let Some(item) = iter.next()
    {
      active_li.push(Box::pin(make(item)));
    }
  }
  (released, failure)
}

/// Single-threaded node-level quota coordinator hosted on worker 0.
pub(crate) struct NodeLeaseHub<S: ConnLeaseStore> {
  store: S,
  node_id: NodeId,
  owner_id: LeaseOwnerId,
  worker_cnt: usize,
  scope_map: RefCell<HashMap<ConnLeaseScope, NodeScopeState>>,
  flight: SingleFlight<ConnLeaseScope>,
  stopped_set: RefCell<HashSet<u32>>,
}

impl<S: ConnLeaseStore> NodeLeaseHub<S> {
  /// Builds a coordinator owning the single slice identity of this node.
  pub(crate) fn new(store: S, node_id: NodeId, owner_id: LeaseOwnerId, worker_cnt: usize) -> Self {
    Self {
      store,
      node_id,
      owner_id,
      worker_cnt: worker_cnt.max(1),
      scope_map: RefCell::new(HashMap::new()),
      flight: SingleFlight::new(),
      stopped_set: RefCell::new(HashSet::new()),
    }
  }

  /// Acquires the per-scope serialization guard.
  async fn lock_scope(&self, scope: ConnLeaseScope) -> FlightLead<'_, ConnLeaseScope> {
    loop {
      if let Some(lead) = self.flight.enter(scope) {
        return lead;
      }
      self.flight.wait(&scope).await;
    }
  }

  /// Serves one core's credit reservation from the node pool or storage.
  async fn reserve(
    &self,
    core_id: u32,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> OrgResult<Option<ConnLeaseSlice>> {
    let scope = req.scope;
    let _lead = self.lock_scope(scope).await;
    let (cached_slice, total_allocated) = {
      let mut map = self.scope_map.borrow_mut();
      let state = map.entry(scope).or_default();
      let unused = state.unused();
      if let Some(node_slice) = state.slice
        && unused >= req.min_granted
      {
        let add = credit_chunk(unused, self.worker_cnt, req.min_granted, req.max_granted);
        return Ok(Some(state.grant_to_core(core_id, add, node_slice)));
      }
      (state.slice, state.total_allocated)
    };
    if total_allocated.saturating_add(req.min_granted) > req.global_cap {
      return Ok(None);
    }
    let node_req = LeaseReq {
      scope,
      node_id: self.node_id,
      owner_id: self.owner_id,
      min_granted: total_allocated.saturating_add(req.min_granted),
      max_granted: req.max_granted,
      ttl_ms: HEARTBEAT_LEASE_TTL_MS,
      global_cap: req.global_cap,
    };
    let Some(node_slice) = self.store.reserve_slice(node_req, budget).await? else {
      let mut map = self.scope_map.borrow_mut();
      if cached_slice.is_none()
        && map.get(&scope).is_some_and(|state| {
          state.slice.is_none() && state.total_allocated == 0 && state.allocated.is_empty()
        })
      {
        map.remove(&scope);
      }
      return Ok(None);
    };
    let mut map = self.scope_map.borrow_mut();
    let state = map.entry(scope).or_default();
    state.slice = Some(node_slice);
    let unused = state.unused();
    if unused < req.min_granted {
      return Ok(None);
    }
    let add = credit_chunk(unused, self.worker_cnt, req.min_granted, req.max_granted);
    Ok(Some(state.grant_to_core(core_id, add, node_slice)))
  }

  /// Returns one core's credits and releases the durable slice once the node is idle.
  async fn release(
    &self,
    core_id: u32,
    slice: ConnLeaseSlice,
    budget: TimeoutBudget,
  ) -> OrgResult<()> {
    let scope = slice.scope;
    let _lead = self.lock_scope(scope).await;
    let release_target = {
      let mut map = self.scope_map.borrow_mut();
      let Some(state) = map.get_mut(&scope) else {
        return Ok(());
      };
      state.release_core(core_id);
      if state.total_allocated > 0 {
        return Ok(());
      }
      state.slice
    };
    let Some(node_slice) = release_target else {
      self.scope_map.borrow_mut().remove(&scope);
      return Ok(());
    };
    match self.store.release_slice(&node_slice, budget).await {
      Ok(()) | Err(OrgError::LeaseLost) => {
        let mut map = self.scope_map.borrow_mut();
        if map
          .get(&scope)
          .is_some_and(|state| state.total_allocated == 0 && state.slice == Some(node_slice))
        {
          map.remove(&scope);
        }
        Ok(())
      }
      Err(err) => Err(err),
    }
  }

  /// Releases every remaining node-level durable slice with bounded concurrency.
  pub(crate) async fn stop(&self) -> OrgResult<usize> {
    let scope_li: Vec<ConnLeaseScope> = self
      .scope_map
      .borrow()
      .iter()
      .filter(|(_, state)| state.slice.is_some())
      .map(|(scope, _)| *scope)
      .collect();
    let (released, failure) = run_bounded(scope_li, NODE_LEASE_RELEASE_CONCURRENCY, |scope| {
      let budget = TimeoutBudget::new(
        Instant::now().checked_add(NODE_LEASE_STOP_TIMEOUT),
        None,
        None,
      );
      async move {
        let _lead = self.lock_scope(scope).await;
        let slice = self
          .scope_map
          .borrow()
          .get(&scope)
          .and_then(|state| state.slice);
        let Some(node_slice) = slice else {
          self.scope_map.borrow_mut().remove(&scope);
          return Ok(false);
        };
        match self.store.release_slice(&node_slice, budget).await {
          Ok(()) | Err(OrgError::LeaseLost) => {
            self.scope_map.borrow_mut().remove(&scope);
            Ok(true)
          }
          Err(err) => Err(err),
        }
      }
    })
    .await;
    match failure {
      Some(err) => Err(err),
      None => Ok(released),
    }
  }

  /// Records a drained worker and reports whether all workers have stopped.
  fn mark_stopped(&self, core_id: u32) -> bool {
    let mut set = self.stopped_set.borrow_mut();
    set.insert(core_id);
    set.len() >= self.worker_cnt
  }
}

/// Runs the node-level lease hub until every worker drains or the stop grace fires.
pub(crate) fn spawn_node_lease_hub<S: ConnLeaseStore + 'static>(
  hub: Rc<NodeLeaseHub<S>>,
  rx: NodeLeaseRx,
  stop: &Shutdown,
) -> Option<JoinHandle<()>> {
  let stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut waiter_li: Vec<MAsyncTx<mpmc::One<()>>> = Vec::new();
    let mut stop_deadline: Option<Instant> = None;
    loop {
      let next = if let Some(deadline) = stop_deadline {
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
          break;
        }
        match select(rx.recv(), sleep(remain)).await {
          Either::Left(Ok(msg)) => Some(msg),
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      } else {
        match select(rx.recv(), stop.wait()).await {
          Either::Left(Ok(msg)) => Some(msg),
          Either::Left(Err(_)) => break,
          Either::Right(()) => {
            stop_deadline = Some(Instant::now() + NODE_LEASE_STOP_TIMEOUT);
            continue;
          }
        }
      };
      let Some(msg) = next else {
        break;
      };
      match msg {
        NodeLeaseMsg::Reserve {
          core_id,
          req,
          budget,
          reply,
        } => {
          let task_hub = Rc::clone(&hub);
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let res = task_hub.reserve(core_id, req, budget).await;
            let _ = reply.try_send(res);
          }) {
            log::debug!("anydbd: failed to spawn node lease reserve task: {err}");
          }
        }
        NodeLeaseMsg::Release {
          core_id,
          slice,
          budget,
          reply,
        } => {
          let task_hub = Rc::clone(&hub);
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let res = task_hub.release(core_id, slice, budget).await;
            let _ = reply.try_send(res);
          }) {
            log::debug!("anydbd: failed to spawn node lease release task: {err}");
          }
        }
        NodeLeaseMsg::WorkerStopped { core_id, reply } => {
          waiter_li.push(reply);
          if hub.mark_stopped(core_id) {
            break;
          }
        }
      }
    }
    if let Err(err) = hub.stop().await {
      log::debug!("anydbd: node lease hub shutdown flush failed: {err}");
    }
    for reply in waiter_li {
      let _ = reply.try_send(());
    }
  })
  .map_err(|err| log::debug!("anydbd: failed to spawn node lease hub: {err}"))
  .ok()
}
