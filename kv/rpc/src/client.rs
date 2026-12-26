//! Auto-routing KV and 2PC participant RPC client with local short-circuit and `StaleEpoch` retry.

mod err;
mod kv_ops;
mod refresh;
mod scan;
mod txn;

use std::{
  cell::{Cell, RefCell},
  fmt::Arguments,
  future::Future,
  ptr,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteResult, RouteRetryErr, RouteTarget,
  StaleInfo, StaleStep,
};
use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoSnapshot};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
use err::{ClientErr, map_rpc_err};
use hio_rpc::{CallBudget, CallOpts, RpcClient, RpcErr};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};
use refresh::{TopoRefreshHub, TopoUpdate, budget_deadline_ns, check_budget_deadline};
use scan::scan_targets_in;

use crate::{
  proto::KvRpcErr,
  server::KvLocalStore,
  util::{new_instance_salt, splitmix64},
};

type PeerMap<D> = HashMap<NodeId, Rc<RpcClient<D>>>;

/// Any-node KV RPC client short-circuiting local shards and auto-retrying stale routes.
pub struct KvRpcClient<D: UdpDriver, S> {
  router: RefCell<ClusterRouter>,
  local_store: S,
  peer_map: RefCell<PeerMap<D>>,
  topo_refresh: Option<Rc<TopoRefreshHub>>,
  timeout: Duration,
  max_retry: u32,
  local_hit_cnt: Cell<u64>,
  remote_rpc_cnt: Cell<u64>,
  idem_salt: u64,
  next_idem: Cell<u64>,
  next_coord_seq: Cell<u64>,
  warn_hook: Option<fn(Arguments<'_>)>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S> {
  /// Creates a routing client backed by `router` and `local_store`.
  pub fn new(router: ClusterRouter, local_store: S, timeout: Duration, max_retry: u32) -> Self {
    let idem_salt = new_instance_salt(router.topo().ver().get(), router.self_node());
    Self {
      router: RefCell::new(router),
      local_store,
      peer_map: RefCell::new(HashMap::new()),
      topo_refresh: None,
      timeout,
      max_retry,
      local_hit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
      idem_salt,
      next_idem: Cell::new(0),
      next_coord_seq: Cell::new(0),
      warn_hook: None,
    }
  }

  /// Registers a warning callback for non-hot-path client error diagnostics.
  #[must_use]
  pub fn with_warn_hook(mut self, hook: fn(Arguments<'_>)) -> Self {
    self.warn_hook = Some(hook);
    self
  }

  pub(super) fn warn(&self, args: Arguments<'_>) {
    if let Some(hook) = self.warn_hook {
      hook(args);
    }
  }

  /// Enables the async topology refresh queue on this client for `StaleEpoch` retries.
  #[must_use]
  pub fn with_topo_refresh_queue(mut self) -> Self {
    self.topo_refresh = Some(Rc::new(TopoRefreshHub::new()));
    self
  }

  /// Non-blockingly nudges the background topology refresh queue for `shard`.
  pub fn nudge_topo_refresh(&self, shard: ShardId) {
    if let Some(hub) = &self.topo_refresh {
      hub.nudge(shard);
    }
  }

  /// Awaits the next `(request_id, shard)` topology refresh request, or `None` once closed/disabled.
  pub async fn next_topo_refresh(&self) -> Option<(u64, ShardId)> {
    let hub = self.topo_refresh.as_ref()?;
    hub.next_request().await
  }

  /// Completes a pending topology refresh request with a full snapshot (or `None` on failure).
  pub fn finish_topo_refresh_snapshot(&self, req_id: u64, snap: Option<TopoSnapshot>) {
    if let Some(hub) = &self.topo_refresh {
      hub.finish(req_id, snap.map(TopoUpdate::Snapshot));
    }
  }

  /// Completes a pending topology refresh request with ordered deltas.
  pub fn finish_topo_refresh_deltas(&self, req_id: u64, deltas: Vec<TopoDelta>) {
    if let Some(hub) = &self.topo_refresh {
      hub.finish(req_id, Some(TopoUpdate::Deltas(deltas)));
    }
  }

  /// Closes the topology refresh queue, waking any waiting calls and subscriber loop.
  pub fn close_topo_refresh(&self) {
    if let Some(hub) = &self.topo_refresh {
      hub.close();
    }
  }

  /// Returns `(queued_count, active_request_count)` in the topology refresh hub.
  pub fn pending_topo_refresh_cnt(&self) -> (usize, usize) {
    self
      .topo_refresh
      .as_ref()
      .map_or((0, 0), |hub| hub.pending_counts())
  }

  pub(crate) fn next_coord_seq(&self) -> u64 {
    let next = self.next_coord_seq.get().wrapping_add(1);
    self.next_coord_seq.set(next);
    next
  }

  fn alloc_idem_key(&self) -> u64 {
    let seq = self.next_idem.get();
    self.next_idem.set(seq.wrapping_add(1));
    let self_addr = ptr::from_ref(self) as usize as u64;
    splitmix64(self.idem_salt ^ self_addr.rotate_left(19) ^ seq).max(1)
  }

  /// Registers or replaces a remote peer `hio_rpc` client under `node`, returning any evicted client.
  pub fn add_peer(&self, node: NodeId, client: RpcClient<D>) -> Option<Rc<RpcClient<D>>> {
    self.peer_map.borrow_mut().insert(node, Rc::new(client))
  }

  /// Removes a peer client from the routing pool (for drain/eviction).
  pub fn remove_peer(&self, node: NodeId) -> Option<Rc<RpcClient<D>>> {
    self.peer_map.borrow_mut().remove(&node)
  }

  /// Returns `true` if `node` currently has a registered RPC client.
  pub fn has_peer(&self, node: NodeId) -> bool {
    self.peer_map.borrow().contains_key(&node)
  }

  /// Returns the registered RPC client for `node`, if present.
  pub fn peer(&self, node: NodeId) -> Option<Rc<RpcClient<D>>> {
    self.peer_map.borrow().get(&node).cloned()
  }

  /// Returns `true` if `node` currently has a live (non-closed, non-draining) RPC client.
  pub fn has_live_peer(&self, node: NodeId) -> bool {
    self
      .peer_map
      .borrow()
      .get(&node)
      .is_some_and(|cli| !cli.is_closed() && !cli.is_peer_draining())
  }

  /// Lists all node IDs currently in the peer connection map.
  pub fn peer_ids(&self) -> Vec<NodeId> {
    self.peer_map.borrow().keys().copied().collect()
  }

  /// Applies an incremental topology delta to the embedded router.
  pub fn apply_delta(&self, delta: &TopoDelta) -> RouteResult<bool> {
    self.router.borrow_mut().apply_delta(delta)
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&self, delta: TopoDelta) -> RouteResult<ApplyOutcome> {
    self.router.borrow_mut().apply_ordered(delta)
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&self, snap: &TopoSnapshot) -> RouteResult<bool> {
    self.router.borrow_mut().install_snapshot(snap)
  }

  /// Exports a snapshot of the embedded topology view.
  pub fn topo_snapshot(&self) -> TopoSnapshot {
    self.router.borrow().snapshot()
  }

  /// Returns the configured virtual shard count.
  pub fn shard_count(&self) -> u32 {
    self.router.borrow().shard_count()
  }

  /// Lists all currently active `DATA`-routable members from the embedded topology view.
  pub fn routable_members(&self) -> Vec<MemberInfo> {
    self
      .router
      .borrow()
      .topo()
      .cluster_topo()
      .member_li
      .iter()
      .filter(|m| m.is_role_routable(NodeRoleMask::DATA))
      .cloned()
      .collect()
  }

  /// Borrows the underlying [`KvLocalStore`].
  pub fn local_store(&self) -> &S {
    &self.local_store
  }

  /// Returns the local node identifier from the embedded router.
  pub fn self_node(&self) -> NodeId {
    self.router.borrow().self_node()
  }

  /// Returns the configured default client RPC timeout.
  pub const fn timeout(&self) -> Duration {
    self.timeout
  }

  /// Returns the current topology commit version.
  pub fn topo_ver(&self) -> u64 {
    self.router.borrow().topo().ver().get()
  }

  /// Derives a shared monotonic [`CallBudget`] capped by `deadline` (if present) and `self.timeout`.
  pub fn call_budget(&self, deadline: Option<DeadlineMs>) -> Result<CallBudget, KvRpcErr> {
    let mut budget = CallBudget::from_timeout(self.timeout);
    if let Some(dl) = deadline {
      if dl.get() == 0 {
        return Err(KvRpcErr::Timeout);
      }
      let now_ms = hio_exec::try_now_ms()
        .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
      if now_ms >= dl.get() {
        return Err(KvRpcErr::Timeout);
      }
      let rem = Duration::from_millis(dl.get().saturating_sub(now_ms));
      let dl_budget = CallBudget::from_timeout(rem);
      if dl_budget.deadline() < budget.deadline() {
        budget = dl_budget;
      }
    }
    Ok(budget)
  }

  /// Resolves the authoritative route target for `key` at `now_ms`.
  pub fn route_key(&self, key: &[u8], now_ms: u64) -> RouteResult<RouteTarget> {
    self.router.borrow().route(key, DeadlineMs(now_ms))
  }

  /// Resolves the authoritative route target for an explicit `shard` at `now_ms`.
  pub fn route_shard(&self, shard: ShardId, now_ms: u64) -> RouteResult<RouteTarget> {
    self.router.borrow().route_shard(shard, DeadlineMs(now_ms))
  }

  /// Resolves all route targets whose keys can overlap `[start, end)` at `now_ms`.
  pub fn scan_targets(
    &self,
    start: &[u8],
    end: &[u8],
    now_ms: u64,
  ) -> RouteResult<Vec<RouteTarget>> {
    let router = self.router.borrow();
    scan_targets_in(&router, start, end, now_ms)
  }

  /// Number of calls served locally without `icode` or network I/O.
  pub fn local_hit_cnt(&self) -> u64 {
    self.local_hit_cnt.get()
  }

  /// Number of calls forwarded to remote peers via `hio_rpc`.
  pub fn remote_rpc_cnt(&self) -> u64 {
    self.remote_rpc_cnt.get()
  }

  fn peer_client(&self, owner: NodeId) -> RouteResult<Rc<RpcClient<D>>> {
    let mut map = self.peer_map.borrow_mut();
    if let Some(cli) = map.get(&owner) {
      if cli.is_closed() || cli.is_peer_draining() {
        map.remove(&owner);
        return Err(RouteErr::Transport(
          format!("peer {owner} connection closed").into(),
        ));
      }
      return Ok(Rc::clone(cli));
    }
    Err(RouteErr::Transport(format!("missing peer {owner}").into()))
  }

  fn evict_peer_if_same(&self, owner: NodeId, failed: &Rc<RpcClient<D>>) {
    let mut map = self.peer_map.borrow_mut();
    if map.get(&owner).is_some_and(|cur| Rc::ptr_eq(cur, failed)) {
      map.remove(&owner);
    }
  }

  pub(super) async fn call_peer_unary<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    owner: NodeId,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> Result<Resp, ClientErr> {
    let client = self.peer_client(owner).map_err(RouteRetryErr::Route)?;
    match client
      .unary_with_opts(service_id, method_id, req, opts)
      .await
    {
      Ok(resp) => Ok(resp),
      Err(err) => {
        self.warn(format_args!("kv_rpc call_peer_unary failed: owner={owner} svc={service_id} method={method_id} err={err}"));
        let should_evict = matches!(
          err,
          RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining
        ) || (matches!(err, RpcErr::Timeout)
          && (client.is_closed() || client.is_peer_draining() || self.topo_refresh.is_some()));
        if should_evict {
          self.evict_peer_if_same(owner, &client);
        }
        Err(map_rpc_err(err))
      }
    }
  }

  fn apply_topo_update(
    &self,
    update: TopoUpdate,
    err_shard: ShardId,
    now: DeadlineMs,
    state: &mut RetryState,
  ) -> RouteResult<bool> {
    let mut router = self.router.borrow_mut();
    match update {
      TopoUpdate::Snapshot(snap) => router.install_snapshot(&snap),
      TopoUpdate::Deltas(deltas) => {
        let mut applied_any = false;
        for d in deltas {
          if state.apply_delta(&mut router, err_shard, now, d)? {
            applied_any = true;
          }
        }
        Ok(applied_any)
      }
    }
  }

  pub(super) async fn request_topo_refresh(
    &self,
    shard: ShardId,
    now_ms: u64,
    budget: CallBudget,
    deadline_ns: u64,
    state: &mut RetryState,
  ) -> Result<bool, ClientErr> {
    let Some(hub) = &self.topo_refresh else {
      return Ok(false);
    };
    let Some(update) = hub
      .request(shard, budget, deadline_ns)
      .await
      .map_err(RouteRetryErr::App)?
    else {
      return Ok(false);
    };
    self
      .apply_topo_update(update, shard, DeadlineMs(now_ms), state)
      .map_err(RouteRetryErr::Route)
  }

  pub(super) async fn retry_backoff(&self, budget: CallBudget, attempt: u32) -> bool {
    let ms = u64::from(attempt.clamp(1, 4)) * 25;
    let Some(rem) = budget.remaining() else {
      return false;
    };
    if rem.is_zero() {
      return false;
    }
    hio_exec::sleep(Duration::from_millis(ms).min(rem)).await;
    !budget.is_expired()
  }

  fn should_warn_client_err(err: &ClientErr) -> bool {
    match err {
      RouteRetryErr::App(KvRpcErr::Timeout | KvRpcErr::NotHeld(_) | KvRpcErr::Unavailable(_)) => {
        true
      }
      RouteRetryErr::App(_) => false,
      RouteRetryErr::Route(_) => true,
    }
  }

  pub(super) async fn exec_routed_with_retry<T, F, Fut>(
    &self,
    key: &[u8],
    now_ms: u64,
    budget: CallBudget,
    exec: F,
  ) -> Result<T, ClientErr>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, ClientErr>>,
  {
    self
      .exec_target_with_retry(RetrySelector::Key(key), now_ms, budget, exec)
      .await
  }

  pub(super) async fn exec_shard_with_retry<T, F, Fut>(
    &self,
    target: RouteTarget,
    budget: CallBudget,
    now_ms: u64,
    exec: F,
  ) -> Result<T, ClientErr>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, ClientErr>>,
  {
    self
      .exec_target_with_retry(
        RetrySelector::Shard {
          initial: Some(target),
          shard: target.shard,
        },
        now_ms,
        budget,
        exec,
      )
      .await
  }

  async fn exec_target_with_retry<T, F, Fut>(
    &self,
    mut selector: RetrySelector<'_>,
    now_ms: u64,
    budget: CallBudget,
    mut exec: F,
  ) -> Result<T, ClientErr>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, ClientErr>>,
  {
    let deadline_ns = budget_deadline_ns(budget).map_err(RouteRetryErr::App)?;
    let now = DeadlineMs(now_ms);
    let mut state = RetryState::new();
    let mut last_target: Option<RouteTarget> = None;
    let res: Result<T, ClientErr> = loop {
      if let Err(err) = check_budget_deadline(budget, deadline_ns) {
        break Err(RouteRetryErr::App(err));
      }
      let resolved = {
        let router = self.router.borrow();
        state.resolve(&router, &mut selector, now)
      };
      let target = match resolved {
        Ok(t) => t,
        Err(RouteErr::NotRoutable(owner)) if self.topo_refresh.is_some() => {
          let err_shard = match &selector {
            RetrySelector::Key(k) => {
              let router = self.router.borrow();
              router.shard_for_key(k).unwrap_or_else(|_| ShardId::new(0))
            }
            RetrySelector::Shard { shard, .. } => *shard,
          };
          let Ok(attempt) = state.bump_attempt(err_shard, self.max_retry) else {
            break Err(RouteRetryErr::Route(RouteErr::NotRoutable(owner)));
          };
          let applied = match self
            .request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut state)
            .await
          {
            Ok(v) => v,
            Err(err) => break Err(err),
          };
          if !applied && (attempt > 3 || !self.retry_backoff(budget, attempt).await) {
            break Err(RouteRetryErr::Route(RouteErr::NotRoutable(owner)));
          }
          continue;
        }
        Err(err) => break Err(RouteRetryErr::Route(err)),
      };
      last_target = Some(target);
      match exec(target).await {
        Ok(val) => break Ok(val),
        Err(
          RouteRetryErr::Route(RouteErr::StaleEpoch {
            shard: err_shard,
            expected,
            hint_owner,
          })
          | RouteRetryErr::App(KvRpcErr::StaleEpoch {
            shard: err_shard,
            expected,
            hint_owner,
          }),
        ) => {
          let stale = StaleInfo {
            target,
            shard: err_shard,
            expected,
            hint_owner,
          };
          let step = match state.prepare_stale(
            &self.router.borrow(),
            &mut selector,
            stale,
            now,
            self.max_retry,
          ) {
            Ok(step) => step,
            Err(err) => break Err(RouteRetryErr::Route(err)),
          };
          if step == StaleStep::NeedRefresh {
            let applied = match self
              .request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut state)
              .await
            {
              Ok(v) => v,
              Err(err) => break Err(err),
            };
            if let Err(err) =
              state.finish_stale(&self.router.borrow(), &mut selector, stale, now, applied)
            {
              break Err(RouteRetryErr::Route(err));
            }
          }
          if self.topo_refresh.is_some() && state.attempt() >= 2 {
            let _ = self.retry_backoff(budget, state.attempt()).await;
          }
        }
        Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard))) if self.topo_refresh.is_some() => {
          let Ok(attempt) = state.bump_attempt(err_shard, self.max_retry) else {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          };
          if let Err(err) = self
            .request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut state)
            .await
          {
            break Err(err);
          }
          let progressed = state
            .resolve(&self.router.borrow(), &mut selector, now)
            .is_ok_and(|next| RetryState::progressed(target, next));
          if !progressed && !self.retry_backoff(budget, attempt).await {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          }
        }
        Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg))) if self.topo_refresh.is_some() => {
          let Ok(attempt) = state.bump_attempt(target.shard, self.max_retry) else {
            break Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg)));
          };
          if let Err(err) = self
            .request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut state)
            .await
          {
            break Err(err);
          }
          let progressed = state
            .resolve(&self.router.borrow(), &mut selector, now)
            .is_ok_and(|next| RetryState::progressed(target, next));
          if !progressed && !self.retry_backoff(budget, attempt).await {
            break Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg)));
          }
        }
        Err(RouteRetryErr::Route(RouteErr::Transport(msg)))
          if !target.is_local && self.topo_refresh.is_some() =>
        {
          if state.bump_attempt(target.shard, self.max_retry).is_err() {
            break Err(RouteRetryErr::Route(RouteErr::Transport(msg)));
          }
          let had_live_before = self.has_live_peer(target.owner);
          let applied_refresh = match self
            .request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut state)
            .await
          {
            Ok(v) => v,
            Err(err) => break Err(err),
          };
          let next = match state.resolve(&self.router.borrow(), &mut selector, now) {
            Ok(t) => t,
            Err(e) => break Err(RouteRetryErr::Route(e)),
          };
          let changed = RetryState::progressed(target, next);
          let reconnected = !had_live_before && (next.is_local || self.has_live_peer(next.owner));
          if !applied_refresh && !changed && !reconnected {
            let transient_peer = msg.contains("missing peer") || msg.contains("connection closed");
            if !transient_peer || !self.retry_backoff(budget, state.attempt()).await {
              break Err(RouteRetryErr::Route(RouteErr::Transport(msg)));
            }
          }
        }
        Err(err) => break Err(err),
      }
    };
    if let Err(ref err) = res
      && Self::should_warn_client_err(err)
    {
      let (sh, ow, loc) = last_target.map_or((0, 0, false), |t| (t.shard.0, t.owner.0, t.is_local));
      let msg = match err {
        RouteRetryErr::Route(e) => e.to_string(),
        RouteRetryErr::App(e) => e.to_string(),
      };
      self.warn(format_args!(
        "kv_rpc exec_target_with_retry err: shard={sh} owner={ow} is_local={loc} attempts={} topo_ver={} err={msg}",
        state.attempt(),
        self.topo_ver()
      ));
    }
    res
  }
}
