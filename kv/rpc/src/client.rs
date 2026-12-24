//! Auto-routing KV and 2PC participant RPC client with local short-circuit and `StaleEpoch` retry.

mod err;
mod refresh;
mod scan;
mod txn;

use std::{
  cell::{Cell, RefCell},
  fmt::Arguments,
  future::Future,
  process, ptr,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_route::{
  ClusterRouter, RouteErr, RouteResult, RouteRetryErr, RouteSource, RouteTarget,
};
use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoOp, TopoSnapshot};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_rpc::{CallBudget, CallOpts, RpcClient, RpcErr};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

use crate::{
  proto::{
    IDEM_UNKNOWN, KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvIdemQueryReq, KvIdemQueryResp,
    KvPutReq, KvRpcErr, KvScanItem, KvScanReq, KvScanResp, M_DELETE, M_GET, M_PUT, M_QUERY_IDEM,
    M_SCAN, SVC_KV,
  },
  server::KvLocalStore,
};

use err::{ClientErr, check_budget, client_err_to_route, map_rpc_err};
use refresh::{TopoRefreshHub, TopoUpdate, budget_deadline_ns, check_budget_deadline};
use scan::{route_shard_in, scan_targets_in};

type PeerMap<D> = HashMap<NodeId, Rc<RpcClient<D>>>;

thread_local! {
  static CLIENT_INSTANCE_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^ (x >> 31)
}

fn new_idem_salt(self_node: NodeId) -> u64 {
  let seq = CLIENT_INSTANCE_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1);
    cell.set(next);
    next
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| {
      u64::try_from(dur.as_nanos()).unwrap_or_else(|_| dur.as_secs().wrapping_mul(1_000_000_007))
    });
  let stack_marker = 0_u8;
  let addr = ptr::from_ref(&stack_marker) as usize as u64;
  let pid = u64::from(process::id());
  let mixed = splitmix64(nanos ^ seq.rotate_left(17))
    ^ splitmix64(addr ^ pid.rotate_left(33))
    ^ splitmix64(self_node.0);
  mixed.max(1)
}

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
  warn_hook: Option<fn(Arguments<'_>)>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S> {
  /// Creates a routing client backed by `router` and `local_store`.
  pub fn new(
    router: ClusterRouter,
    local_store: S,
    timeout: Duration,
    max_retry: u32,
  ) -> Self {
    let idem_salt = new_idem_salt(router.self_node());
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

  fn alloc_idem_key(&self) -> u64 {
    let seq = self.next_idem.get();
    self.next_idem.set(seq.wrapping_add(1));
    splitmix64(self.idem_salt ^ seq).max(1)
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
    let router = self.router.borrow();
    route_shard_in(&router, shard, DeadlineMs(now_ms))
  }

  /// Resolves all route targets whose keys can overlap `[start, end)` at `now_ms`.
  pub fn scan_targets(&self, start: &[u8], end: &[u8], now_ms: u64) -> RouteResult<Vec<RouteTarget>> {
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
    match client.unary_with_opts(service_id, method_id, req, opts).await {
      Ok(resp) => Ok(resp),
      Err(err) => {
        self.warn(format_args!("kv_rpc call_peer_unary failed: owner={owner} svc={service_id} method={method_id} err={err}"));
        let should_evict = matches!(err, RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining)
          || (matches!(err, RpcErr::Timeout)
            && (client.is_closed() || client.is_peer_draining() || self.topo_refresh.is_some()));
        if should_evict {
          self.evict_peer_if_same(owner, &client);
        }
        Err(map_rpc_err(err))
      }
    }
  }

  fn resolve_target_with_hint(
    &self,
    key: &[u8],
    now: DeadlineMs,
    round_hint: Option<(ShardId, NodeId, Epoch)>,
  ) -> RouteResult<RouteTarget> {
    let router = self.router.borrow();
    let base = router.route(key, now)?;
    if base.source == RouteSource::PrefixOverride {
      return Ok(base);
    }
    if let Some((hint_shard, hint_owner, hint_epoch)) = round_hint
      && hint_shard == base.shard
      && base.shard_epoch.is_none_or(|cur| hint_epoch > cur)
      && router
        .topo()
        .shard_max_epoch(hint_shard)
        .is_none_or(|max_ep| hint_epoch > max_ep)
      && router
        .topo()
        .member(hint_owner)
        .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
    {
      return Ok(RouteTarget {
        shard: hint_shard,
        owner: hint_owner,
        route_ver: base.route_ver,
        shard_epoch: Some(hint_epoch),
        is_local: hint_owner == router.self_node(),
        source: RouteSource::ShardOverride,
      });
    }
    Ok(base)
  }

  fn apply_topo_update(
    &self,
    update: TopoUpdate,
    err_shard: ShardId,
    now: DeadlineMs,
    round_hint: &mut Option<(ShardId, NodeId, Epoch)>,
  ) -> RouteResult<bool> {
    let mut router = self.router.borrow_mut();
    match update {
      TopoUpdate::Snapshot(snap) => router.install_snapshot(&snap),
      TopoUpdate::Deltas(deltas) => {
        let mut applied_any = false;
        for d in deltas {
          match router.apply_ordered(d.clone())? {
            ApplyOutcome::Applied(li) if !li.is_empty() => {
              applied_any = true;
            }
            ApplyOutcome::BufferedGap { .. } => {
              for op in &d.op_li {
                if let TopoOp::SetShardOverride { shard, entry } = op
                  && *shard == err_shard
                  && !entry.is_expired(now)
                  && router
                    .topo()
                    .shard_max_epoch(*shard)
                    .is_none_or(|max_ep| entry.epoch > max_ep)
                  && router
                    .topo()
                    .member(entry.owner)
                    .is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
                {
                  *round_hint = Some((*shard, entry.owner, entry.epoch));
                }
              }
            }
            _ => {}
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
    deadline_ns: Option<u64>,
    round_hint: &mut Option<(ShardId, NodeId, Epoch)>,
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
      .apply_topo_update(update, shard, DeadlineMs(now_ms), round_hint)
      .map_err(RouteRetryErr::Route)
  }

  pub(super) async fn retry_backoff(&self, budget: CallBudget, attempt: u32) -> bool {
    let ms = u64::from(attempt.clamp(1, 4)) * 25;
    let Some(rem) = budget.remaining() else { return false; };
    if rem.is_zero() { return false; }
    hio_exec::sleep(Duration::from_millis(ms).min(rem)).await;
    !budget.is_expired()
  }

  fn should_warn_client_err(err: &ClientErr) -> bool {
    match err {
      RouteRetryErr::App(
        KvRpcErr::Timeout | KvRpcErr::NotHeld(_) | KvRpcErr::Unavailable(_),
      ) => true,
      RouteRetryErr::App(_) => false,
      RouteRetryErr::Route(_) => true,
    }
  }

  pub(super) async fn exec_routed_with_retry<T, F, Fut>(
    &self,
    key: &[u8],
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
    let mut attempt = 0_u32;
    let mut round_hint: Option<(ShardId, NodeId, Epoch)> = None;
    let mut last_target: Option<RouteTarget> = None;
    let res: Result<T, ClientErr> = loop {
      if let Err(err) = check_budget_deadline(budget, deadline_ns) {
        break Err(RouteRetryErr::App(err));
      }
      let target = match self.resolve_target_with_hint(key, now, round_hint) {
        Ok(t) => t,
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
          attempt = attempt.saturating_add(1);
          if attempt > self.max_retry {
            break Err(RouteRetryErr::Route(RouteErr::RetryExhausted {
              shard: err_shard,
              attempt,
            }));
          }
          let need_refresh = target.source == RouteSource::PrefixOverride || hint_owner.is_none_or(|owner| {
            !self.router.borrow().topo().member(owner).is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
          });
          let mut applied_refresh = if need_refresh {
            match self.request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut round_hint).await {
              Ok(v) => v,
              Err(err) => break Err(err),
            }
          } else { false };
          if !applied_refresh && target.source != RouteSource::PrefixOverride
            && let Some(new_owner) = hint_owner
            && self.router.borrow().topo().member(new_owner).is_some_and(|m| m.is_role_routable(NodeRoleMask::DATA))
            && target.shard_epoch.is_none_or(|cur| expected > cur)
            && self.router.borrow().topo().shard_max_epoch(err_shard).is_none_or(|max_ep| expected > max_ep)
          { round_hint = Some((err_shard, new_owner, expected)); }
          let next = match self.resolve_target_with_hint(key, now, round_hint) {
            Ok(t) => t,
            Err(e) => break Err(RouteRetryErr::Route(e)),
          };
          let progressed = next.shard != target.shard || next.owner != target.owner || next.shard_epoch != target.shard_epoch;
          if !progressed && !need_refresh {
            applied_refresh = match self.request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut round_hint).await {
              Ok(v) => v,
              Err(err) => break Err(err),
            };
            let next2 = match self.resolve_target_with_hint(key, now, round_hint) {
              Ok(t) => t,
              Err(e) => break Err(RouteRetryErr::Route(e)),
            };
            if next2.shard != target.shard || next2.owner != target.owner || next2.shard_epoch != target.shard_epoch { continue; }
          }
          if !progressed && !applied_refresh {
            break Err(RouteRetryErr::Route(RouteErr::StaleEpoch {
              shard: err_shard,
              expected,
              hint_owner,
            }));
          }
        }
        Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard))) if self.topo_refresh.is_some() => {
          attempt = attempt.saturating_add(1);
          if attempt > self.max_retry {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          }
          if let Err(err) = self.request_topo_refresh(err_shard, now_ms, budget, deadline_ns, &mut round_hint).await {
            break Err(err);
          }
          if !self.retry_backoff(budget, attempt).await {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          }
        }
        Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg))) if self.topo_refresh.is_some() => {
          attempt = attempt.saturating_add(1);
          if attempt > self.max_retry {
            break Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg)));
          }
          if let Err(err) = self.request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut round_hint).await {
            break Err(err);
          }
          if !self.retry_backoff(budget, attempt).await {
            break Err(RouteRetryErr::App(KvRpcErr::Unavailable(msg)));
          }
        }
        Err(RouteRetryErr::Route(RouteErr::Transport(msg))) if !target.is_local && self.topo_refresh.is_some() => {
          attempt = attempt.saturating_add(1);
          if attempt > self.max_retry {
            break Err(RouteRetryErr::Route(RouteErr::Transport(msg)));
          }
          let had_live_before = self.has_live_peer(target.owner);
          let applied_refresh = match self.request_topo_refresh(target.shard, now_ms, budget, deadline_ns, &mut round_hint).await {
            Ok(v) => v,
            Err(err) => break Err(err),
          };
          let next = match self.resolve_target_with_hint(key, now, round_hint) {
            Ok(t) => t,
            Err(e) => break Err(RouteRetryErr::Route(e)),
          };
          let changed = next.shard != target.shard || next.owner != target.owner || next.shard_epoch != target.shard_epoch;
          let reconnected = !had_live_before && (next.is_local || self.has_live_peer(next.owner));
          if !applied_refresh && !changed && !reconnected {
            break Err(RouteRetryErr::Route(RouteErr::Transport(msg)));
          }
        }
        Err(err) => break Err(err),
      }
    };
    if let Err(ref err) = res && Self::should_warn_client_err(err) {
      let (sh, ow, loc) = last_target.map_or((0, 0, false), |t| (t.shard.0, t.owner.0, t.is_local));
      let msg = match err {
        RouteRetryErr::Route(e) => e.to_string(),
        RouteRetryErr::App(e) => e.to_string(),
      };
      self.warn(format_args!("kv_rpc exec_routed_with_retry err: shard={sh} owner={ow} is_local={loc} attempts={attempt} topo_ver={} err={msg}", self.topo_ver()));
    }
    res
  }

  /// Point read routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn get(&self, key: &[u8], now_ms: u64) -> RouteResult<Option<Vec<u8>>> {
    let budget = CallBudget::from_timeout(self.timeout);
    self.get_with_budget(key, now_ms, budget).await
  }

  /// Point read sharing an explicit monotonic `budget` across retries.
  pub async fn get_with_budget(
    &self,
    key: &[u8],
    now_ms: u64,
    budget: CallBudget,
  ) -> RouteResult<Option<Vec<u8>>> {
    self
      .exec_routed_with_retry(key, now_ms, budget, |target| async move {
        check_budget(budget)?;
        if target.is_local {
          self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
          return self
            .local_store
            .get(target.shard, target.shard_epoch, key)
            .await
            .map_err(RouteRetryErr::App);
        }
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KvGetReq {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          key: key.to_vec(),
        };
        let resp: KvGetResp = self
          .call_peer_unary(
            target.owner,
            SVC_KV,
            M_GET,
            &req,
            CallOpts::default().with_budget(budget),
          )
          .await?;
        Ok(if resp.found { Some(resp.val) } else { None })
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Point write routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn put(&self, key: Vec<u8>, val: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    self
      .put_with_idem(key, val, now_ms, self.alloc_idem_key())
      .await
  }

  /// Point write carrying an explicit idempotency key under one monotonic budget.
  pub async fn put_with_idem(
    &self,
    key: Vec<u8>,
    val: Vec<u8>,
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<()> {
    let budget = CallBudget::from_timeout(self.timeout);
    let key_ref = key.clone();
    self
      .exec_routed_with_retry(&key_ref, now_ms, budget, |target| {
        let k = key.clone();
        let v = val.clone();
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .put(target.shard, target.shard_epoch, k, v)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let req = KvPutReq {
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            key: k,
            val: v,
          };
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_PUT,
              &req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Tombstone delete routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn delete(&self, key: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    self.delete_with_idem(key, now_ms, self.alloc_idem_key()).await
  }

  /// Tombstone delete carrying an explicit idempotency key under one monotonic budget.
  pub async fn delete_with_idem(
    &self,
    key: Vec<u8>,
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<()> {
    let budget = CallBudget::from_timeout(self.timeout);
    let key_ref = key.clone();
    self
      .exec_routed_with_retry(&key_ref, now_ms, budget, |target| {
        let k = key.clone();
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .delete(target.shard, target.shard_epoch, k)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let req = KvDeleteReq {
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            key: k,
          };
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_DELETE,
              &req,
              CallOpts::default().with_budget(budget).with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Queries the terminal outcome of a previously submitted idempotent write.
  pub async fn query_idem(
    &self,
    key: &[u8],
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<KvIdemQueryResp> {
    let budget = CallBudget::from_timeout(self.timeout);
    let target = self.router.borrow().route(key, DeadlineMs(now_ms))?;
    if target.is_local {
      return Ok(KvIdemQueryResp {
        state: IDEM_UNKNOWN,
        err_code: 0,
        err_msg: String::new(),
      });
    }
    self
      .call_peer_unary(
        target.owner,
        SVC_KV,
        M_QUERY_IDEM,
        &KvIdemQueryReq { idem_key },
        CallOpts::default().with_budget(budget),
      )
      .await
      .map_err(client_err_to_route)
  }

  /// Bounded scan routed by `start` key with `StaleEpoch` auto-retry.
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: u32,
    now_ms: u64,
  ) -> RouteResult<Vec<KvScanItem>> {
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .exec_routed_with_retry(start, now_ms, budget, |target| async move {
        check_budget(budget)?;
        let req = KvScanReq {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          start: start.to_vec(),
          end: end.to_vec(),
          reverse,
          limit,
        };
        if target.is_local {
          self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
          return self
            .local_store
            .scan(target.shard, target.shard_epoch, &req)
            .await
            .map_err(RouteRetryErr::App);
        }
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let resp: KvScanResp = self
          .call_peer_unary(
            target.owner,
            SVC_KV,
            M_SCAN,
            &req,
            CallOpts::default().with_budget(budget),
          )
          .await?;
        Ok(resp.item_li)
      })
      .await
      .map_err(client_err_to_route)
  }
}
