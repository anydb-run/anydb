//! Auto-routing KV and 2PC participant RPC client with local short-circuit and `StaleEpoch` retry.

mod err;
mod kv_ops;
mod peers;
mod reader;
mod refresh;
mod scan;
mod txn;
mod txn_fenced;

use std::{
  cell::{Cell, RefCell},
  fmt::Arguments,
  future::Future,
  marker::PhantomData,
  ptr,
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteResult, RouteRetryErr, RouteTarget,
  StaleInfo, StaleStep, TransportKind,
};
use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoSnapshot};
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
pub(crate) use err::route_err_to_kv;
use err::{ClientErr, deadline_err, map_rpc_err, timeout_err};
use hio_ctrl::ExpBackoff;
use hio_exec::salt::{instance_salt, splitmix64};
use hio_quic_plain::PlainConn;
use hio_rpc::{CallBudget, CallOpts, MultiPathRpcClient, Plane, RpcConn, RpcErr};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};
use refresh::{
  TopoRefreshHub, TopoUpdate, budget_deadline_ns, check_budget_deadline, timeout_at_deadline,
};
use scan::{ScanTargetCache, scan_targets_in};

use crate::{proto::KvRpcErr, server::KvLocalStore};

const RETRY_BACKOFF_POLICY: ExpBackoff = ExpBackoff::new(25_000, 100_000, 2);
const PROBE_RETRY_POLICY: ExpBackoff = ExpBackoff::new(110_000, 220_000, 2);
const PROBE_RETRY_SLACK: Duration = Duration::from_millis(20);
const MAX_OVERLOAD_RETRIES: u32 = 1;
const OVERLOAD_WARN_INTERVAL_MS: u64 = 1_000;

type PeerMap<C> = HashMap<NodeId, Rc<MultiPathRpcClient<C>>>;

/// Any-node KV RPC client short-circuiting local shards and auto-retrying stale routes.
pub struct KvRpcClient<D: UdpDriver, S, C: RpcConn = PlainConn<D>> {
  router: RefCell<ClusterRouter>,
  scan_cache: RefCell<Option<ScanTargetCache>>,
  local_store: S,
  peer_map: RefCell<PeerMap<C>>,
  topo_refresh: Option<Rc<TopoRefreshHub>>,
  timeout: Duration,
  max_retry: u32,
  local_hit_cnt: Cell<u64>,
  remote_rpc_cnt: Cell<u64>,
  idem_salt: u64,
  next_idem: Cell<u64>,
  next_coord_seq: Cell<u64>,
  last_overload_warn_ms: Cell<u64>,
  warn_hook: Option<fn(Arguments<'_>)>,
  _driver: PhantomData<D>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  /// Creates a routing client backed by `router` and `local_store`.
  pub fn new(router: ClusterRouter, local_store: S, timeout: Duration, max_retry: u32) -> Self {
    let idem_salt = instance_salt(router.topo().ver().get() ^ router.self_node().0.rotate_left(23));
    Self {
      router: RefCell::new(router),
      scan_cache: RefCell::new(None),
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
      last_overload_warn_ms: Cell::new(0),
      warn_hook: None,
      _driver: PhantomData,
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

  fn warn_call_peer_failed(&self, owner: NodeId, service_id: u32, method_id: u32, err: &RpcErr) {
    if matches!(err, RpcErr::Overloaded | RpcErr::StreamLimit) {
      let now = hio_exec::try_now_ms().unwrap_or(0);
      let last = self.last_overload_warn_ms.get();
      if now != 0 && last != 0 && now.saturating_sub(last) < OVERLOAD_WARN_INTERVAL_MS {
        return;
      }
      if now != 0 {
        self.last_overload_warn_ms.set(now);
      }
    }
    self.warn(format_args!(
      "kv_rpc call_peer_unary failed: owner={owner} svc={service_id} method={method_id} err={err}"
    ));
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

  pub(super) fn invalidate_scan_cache(&self) {
    *self.scan_cache.borrow_mut() = None;
  }

  /// Clears cached hints for `shard` and triggers a background topology refresh.
  pub fn invalidate_shard_route(&self, shard: ShardId) {
    let _ = self.router.borrow_mut().clear_shard_hint(shard);
    self.invalidate_scan_cache();
    self.nudge_topo_refresh(shard);
  }

  pub(super) fn invalidate_on_route_err<T>(&self, shard: ShardId, res: &Result<T, ClientErr>) {
    match res {
      Err(RouteRetryErr::Route(RouteErr::Transport { kind, .. })) if kind.is_transient_peer() => {
        self.nudge_topo_refresh(shard);
      }
      Err(
        RouteRetryErr::App(KvRpcErr::NotHeld(err_shard))
        | RouteRetryErr::App(KvRpcErr::StaleEpoch {
          shard: err_shard, ..
        }),
      ) => {
        self.invalidate_shard_route(*err_shard);
        if *err_shard != shard {
          self.invalidate_shard_route(shard);
        }
      }
      _ => {}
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

  /// Applies an incremental topology delta to the embedded router.
  pub fn apply_delta(&self, delta: &TopoDelta) -> RouteResult<bool> {
    let res = self.router.borrow_mut().apply_delta(delta);
    self.invalidate_scan_cache();
    res
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering gaps.
  pub fn apply_ordered(&self, delta: TopoDelta) -> RouteResult<ApplyOutcome> {
    let res = self.router.borrow_mut().apply_ordered(delta);
    self.invalidate_scan_cache();
    res
  }

  /// Atomically validates and installs a full [`TopoSnapshot`].
  pub fn install_snapshot(&self, snap: &TopoSnapshot) -> RouteResult<bool> {
    let res = self.router.borrow_mut().install_snapshot(snap);
    self.invalidate_scan_cache();
    res
  }

  /// Exports a snapshot of the embedded topology view.
  pub fn topo_snapshot(&self) -> TopoSnapshot {
    self.router.borrow().snapshot()
  }

  /// Returns the local member incarnation without cloning the full topology snapshot.
  pub fn self_member_incarnation(&self) -> Option<u64> {
    let router = self.router.borrow();
    let self_node = router.self_node();
    router
      .topo()
      .member(self_node)
      .filter(|m| m.state != MemberState::Down)
      .map(|m| m.incarnation)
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
      if let (Some(dl_ns), Some(budget_ns)) = (dl_budget.deadline_ns(), budget.deadline_ns())
        && dl_ns < budget_ns
      {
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
    let mut cache = self.scan_cache.borrow_mut();
    scan_targets_in(&mut cache, &router, start, end, now_ms)
  }

  /// Number of calls served locally without `icode` or network I/O.
  pub fn local_hit_cnt(&self) -> u64 {
    self.local_hit_cnt.get()
  }

  /// Records one in-process local-primary bypass hit without remote RPC overhead.
  pub fn record_local_hit(&self) {
    self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
  }

  /// Number of calls forwarded to remote peers via `hio_rpc`.
  pub fn remote_rpc_cnt(&self) -> u64 {
    self.remote_rpc_cnt.get()
  }

  pub(super) async fn call_peer_unary<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    owner: NodeId,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> Result<Resp, ClientErr> {
    self
      .call_peer_with_mode(owner, (service_id, method_id, false), req, opts)
      .await
  }

  pub(super) async fn call_peer_read<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    owner: NodeId,
    service_id: u32,
    method_id: u32,
    req: &Req,
    opts: CallOpts,
  ) -> Result<Resp, ClientErr> {
    self
      .call_peer_with_mode(owner, (service_id, method_id, true), req, opts)
      .await
  }

  pub(super) async fn call_peer_with_mode<Req: icode::Encode, Resp: for<'a> icode::Decode<'a>>(
    &self,
    owner: NodeId,
    rpc: (u32, u32, bool),
    req: &Req,
    opts: CallOpts,
  ) -> Result<Resp, ClientErr> {
    let (service_id, method_id, read_only) = rpc;
    let mp = self.peer_client(owner).map_err(RouteRetryErr::Route)?;
    let plan = Self::plan_for_peer(&mp, method_id, read_only);
    let probed = Self::fast_failover_probe_budget(&mp, plan, method_id, &opts, read_only);
    let first_opts = match probed {
      Some(probe_budget) => opts.clone().with_budget(probe_budget),
      None => opts.clone(),
    };
    let mut res = mp
      .unary_with_plan(plan, service_id, method_id, req, first_opts)
      .await;
    if probed.is_some() && matches!(res, Err(RpcErr::Timeout)) {
      let delay = PROBE_RETRY_POLICY.equal_jitter_delay(0);
      if opts
        .budget
        .is_none_or(|b| b.remaining().is_some_and(|r| r > delay + PROBE_RETRY_SLACK))
      {
        // Allow transiently tripped path circuits from the short probe to half-open before retry.
        hio_exec::sleep(delay).await;
        res = mp
          .unary_with_plan(plan, service_id, method_id, req, opts.clone())
          .await;
      }
    }
    if read_only || opts.idem_key.is_some() {
      for attempt in 0..2_u32 {
        if !matches!(res, Err(RpcErr::Closed)) || !mp.has_open_path(Plane::Data) {
          break;
        }
        let delay = PROBE_RETRY_POLICY.equal_jitter_delay(attempt);
        if opts
          .budget
          .is_some_and(|b| b.remaining().is_none_or(|r| r <= delay + PROBE_RETRY_SLACK))
        {
          break;
        }
        // Wait for transiently `CircuitOpen` paths on an open peer pool to half-open.
        hio_exec::sleep(delay).await;
        res = mp
          .unary_with_plan(plan, service_id, method_id, req, opts.clone())
          .await;
      }
    }
    match res {
      Ok(resp) => Ok(resp),
      Err(err) => {
        self.warn_call_peer_failed(owner, service_id, method_id, &err);
        if !mp.has_open_path(Plane::Data) {
          self.evict_peer_if_same(owner, &mp);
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
    let res = {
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
    };
    self.invalidate_scan_cache();
    res
  }

  pub(super) async fn request_topo_refresh(
    &self,
    shard: ShardId,
    now_ms: u64,
    deadline_ns: u64,
    state: &mut RetryState,
  ) -> Result<bool, ClientErr> {
    let Some(hub) = &self.topo_refresh else {
      return Ok(false);
    };
    let Some(update) = hub
      .request(shard, deadline_ns)
      .await
      .map_err(deadline_err)?
    else {
      return Ok(false);
    };
    self
      .apply_topo_update(update, shard, DeadlineMs(now_ms), state)
      .map_err(RouteRetryErr::Route)
  }

  pub(super) async fn retry_backoff(&self, budget: CallBudget, attempt: u32) -> bool {
    let Some(rem) = budget.remaining().filter(|r| !r.is_zero()) else {
      return false;
    };
    let delay = RETRY_BACKOFF_POLICY.equal_jitter_delay(
      attempt
        .saturating_sub(1)
        .min(RETRY_BACKOFF_POLICY.max_shift()),
    );
    hio_exec::sleep(delay.min(rem)).await;
    !budget.is_expired()
  }

  fn should_warn_client_err(err: &ClientErr) -> bool {
    matches!(
      err,
      RouteRetryErr::Route(_)
        | RouteRetryErr::App(KvRpcErr::Timeout | KvRpcErr::NotHeld(_) | KvRpcErr::Unavailable(_))
    )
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
    self
      .exec_with_state(RetrySelector::Key(key), now_ms, budget, (), |t, ()| {
        let fut = exec(t);
        async move { ((), fut.await) }
      })
      .await
  }

  pub(super) async fn exec_shard_with_retry<T, F, Fut>(
    &self,
    target: RouteTarget,
    budget: CallBudget,
    now_ms: u64,
    mut exec: F,
  ) -> Result<T, ClientErr>
  where
    F: FnMut(RouteTarget) -> Fut,
    Fut: Future<Output = Result<T, ClientErr>>,
  {
    let sel = RetrySelector::Shard {
      initial: Some(target),
      shard: target.shard,
    };
    self
      .exec_with_state(sel, now_ms, budget, (), |t, ()| {
        let fut = exec(t);
        async move { ((), fut.await) }
      })
      .await
  }

  pub(super) async fn exec_with_state<St, T, F, Fut>(
    &self,
    mut selector: RetrySelector<'_>,
    now_ms: u64,
    budget: CallBudget,
    mut carry: St,
    mut exec: F,
  ) -> Result<T, ClientErr>
  where
    F: FnMut(RouteTarget, St) -> Fut,
    Fut: Future<Output = (St, Result<T, ClientErr>)>,
  {
    let deadline_ns = budget_deadline_ns(budget).map_err(deadline_err)?;
    let now = DeadlineMs(now_ms);
    let mut state = RetryState::new();
    let mut last_target: Option<RouteTarget> = None;
    let mut overload_retries = 0_u32;
    let res: Result<T, ClientErr> = loop {
      if let Err(err) = check_budget_deadline(deadline_ns) {
        break Err(deadline_err(err));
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
              let shard_res = self.router.borrow().shard_for_key(k);
              match shard_res {
                Ok(shard) => shard,
                Err(err) => break Err(RouteRetryErr::Route(err)),
              }
            }
            RetrySelector::Shard { shard, .. } => *shard,
          };
          let Ok(attempt) = state.bump_attempt(err_shard, self.max_retry) else {
            break Err(RouteRetryErr::Route(RouteErr::NotRoutable(owner)));
          };
          let applied = match self
            .request_topo_refresh(err_shard, now_ms, deadline_ns, &mut state)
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
      let (next_carry, step_res) = match timeout_at_deadline(deadline_ns, exec(target, carry)).await
      {
        Ok(res) => res,
        Err(err) => break Err(deadline_err(err)),
      };
      carry = next_carry;
      match step_res {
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
              .request_topo_refresh(err_shard, now_ms, deadline_ns, &mut state)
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
          } else if let Some(hub) = &self.topo_refresh {
            // Wake background node_topo_sync without blocking RetryNow on StaleEpoch hints.
            hub.nudge(err_shard);
          }
          if self.topo_refresh.is_some()
            && state.attempt() >= 2
            && !self.retry_backoff(budget, state.attempt()).await
          {
            break Err(timeout_err());
          }
        }
        Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard))) => {
          let _ = self.router.borrow_mut().clear_shard_hint(err_shard);
          state.clear_round_hint(err_shard);
          if target.shard != err_shard {
            let _ = self.router.borrow_mut().clear_shard_hint(target.shard);
            state.clear_round_hint(target.shard);
          }
          self.invalidate_scan_cache();
          if self.topo_refresh.is_none() {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          }
          let Ok(attempt) = state.bump_attempt(err_shard, self.max_retry) else {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          };
          if let Err(refresh_err) = self
            .request_topo_refresh(err_shard, now_ms, deadline_ns, &mut state)
            .await
          {
            break Err(refresh_err);
          }
          let progressed = state
            .resolve(&self.router.borrow(), &mut selector, now)
            .is_ok_and(|next| RetryState::progressed(target, next));
          if !progressed && !self.retry_backoff(budget, attempt).await {
            break Err(RouteRetryErr::App(KvRpcErr::NotHeld(err_shard)));
          }
        }
        Err(err @ RouteRetryErr::App(KvRpcErr::Unavailable(_))) if self.topo_refresh.is_some() => {
          let err_shard = target.shard;
          let Ok(attempt) = state.bump_attempt(err_shard, self.max_retry) else {
            break Err(err);
          };
          if let Err(refresh_err) = self
            .request_topo_refresh(err_shard, now_ms, deadline_ns, &mut state)
            .await
          {
            break Err(refresh_err);
          }
          let progressed = state
            .resolve(&self.router.borrow(), &mut selector, now)
            .is_ok_and(|next| RetryState::progressed(target, next));
          if !progressed && !self.retry_backoff(budget, attempt).await {
            break Err(err);
          }
        }
        Err(RouteRetryErr::Route(RouteErr::Transport { kind, detail })) => {
          let err = RouteErr::Transport { kind, detail };
          match kind {
            TransportKind::Overloaded => {
              // Stream-credit saturation is backpressure: never refresh topology or evict healthy
              // peers, and retry at most once after a short pause for MaxStreams replenishment.
              if overload_retries >= MAX_OVERLOAD_RETRIES
                || state.bump_attempt(target.shard, self.max_retry).is_err()
              {
                break Err(RouteRetryErr::Route(err));
              }
              overload_retries = overload_retries.saturating_add(1);
              if !self.retry_backoff(budget, 1).await {
                break Err(RouteRetryErr::Route(err));
              }
            }
            TransportKind::PeerMissing | TransportKind::PeerClosed
              if self.topo_refresh.is_none() =>
            {
              break Err(RouteRetryErr::Route(err));
            }
            kind if kind.is_transient_peer() && !target.is_local => {
              if state.bump_attempt(target.shard, self.max_retry).is_err() {
                break Err(RouteRetryErr::Route(err));
              }
              let had_live_before = self.has_live_peer(target.owner);
              let applied_refresh = match self
                .request_topo_refresh(target.shard, now_ms, deadline_ns, &mut state)
                .await
              {
                Ok(v) => v,
                Err(refresh_err) => break Err(refresh_err),
              };
              let next = match state.resolve(&self.router.borrow(), &mut selector, now) {
                Ok(t) => t,
                Err(e) => break Err(RouteRetryErr::Route(e)),
              };
              let changed = RetryState::progressed(target, next);
              let reconnected =
                !had_live_before && (next.is_local || self.has_live_peer(next.owner));
              if !reconnected && !applied_refresh && !changed {
                if !self.retry_backoff(budget, state.attempt()).await {
                  break Err(RouteRetryErr::Route(err));
                }
                let latest = match state.resolve(&self.router.borrow(), &mut selector, now) {
                  Ok(latest) => latest,
                  Err(err) => break Err(RouteRetryErr::Route(err)),
                };
                if !RetryState::progressed(target, latest)
                  && !latest.is_local
                  && !self.has_live_peer(latest.owner)
                  && let Err(err) = self
                    .request_topo_refresh(latest.shard, now_ms, deadline_ns, &mut state)
                    .await
                {
                  break Err(err);
                }
              }
            }
            _ => break Err(RouteRetryErr::Route(err)),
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
        "kv_rpc exec_with_state err: shard={sh} owner={ow} is_local={loc} attempts={} topo_ver={} err={msg}",
        state.attempt(),
        self.topo_ver()
      ));
    }
    res
  }
}
