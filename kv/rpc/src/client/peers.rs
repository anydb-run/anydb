//! Peer connection pool management for [`super::KvRpcClient`].

use std::{net::SocketAddr, rc::Rc, time::Duration};

use anydb_cluster_route::{RouteResult, RouteRetryErr, TransportKind};
use anydb_spi_type::NodeId;
use hio_ctrl::ExpBackoff;
use hio_quic_plain::PlainConn;
use hio_rpc::{
  CallBudget, CallOpts, CallPlan, EcfBlestPathSelector, MAX_PATHS, MultiPathCfg,
  MultiPathRpcClient, PathMeta, PathSlotView, PathState, Plane, PlaneMask, RpcClient, RpcConn,
  RpcErr, SchedMode,
};
use hio_trait::UdpDriver;

use super::{
  KvRpcClient,
  err::{ClientErr, map_rpc_err, route_transport_err},
};

const PROBE_RETRY_POLICY: ExpBackoff = ExpBackoff::new(110_000, 220_000, 2);
const PROBE_RETRY_SLACK: Duration = Duration::from_millis(20);
const OVERLOAD_WARN_INTERVAL_MS: u64 = 1_000;
use crate::{
  proto::{
    M_POLL_CDC, M_READER_REGISTER, M_SCAN, M_TXN_BATCH_GET_LEASED, M_TXN_DELETE_RANGE,
    M_TXN_GET_LEASED, M_TXN_LOCK, M_TXN_MULTI_BATCH_GET, M_TXN_SCAN, M_TXN_SCAN_LEASED,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S, PlainConn<D>> {
  /// Registers or replaces a single-path remote peer `hio_rpc` client under `node`.
  pub fn add_peer(
    &self,
    node: NodeId,
    client: RpcClient<D>,
  ) -> Option<Rc<MultiPathRpcClient<PlainConn<D>>>> {
    let conn = client.as_conn_client().conn().clone();
    let meta = PathMeta::new(conn.peer_addr()).with_planes(PlaneMask::DATA);
    self.add_peer_paths(node, [(meta, conn)])
  }
}

impl<D: UdpDriver + 'static, S: KvLocalStore, C: RpcConn + 'static> KvRpcClient<D, S, C> {
  fn filter_data_metas(metas: &[PathMeta]) -> Vec<PathMeta> {
    let mut out: Vec<PathMeta> = Vec::with_capacity(metas.len().min(MAX_PATHS));
    for meta in metas {
      if meta.planes.contains(Plane::Data) && !out.iter().any(|seen| seen.addr == meta.addr) {
        out.push(*meta);
        if out.len() >= MAX_PATHS {
          break;
        }
      }
    }
    out
  }

  /// Registers or replaces a multi-path `PlaneMask::DATA` client pool under `node`.
  pub fn add_peer_paths(
    &self,
    node: NodeId,
    paths: impl IntoIterator<Item = (PathMeta, C)>,
  ) -> Option<Rc<MultiPathRpcClient<C>>> {
    let cfg = MultiPathCfg {
      fail_threshold: 1,
      ..MultiPathCfg::default()
    };
    let mp = Rc::new(MultiPathRpcClient::new(cfg, EcfBlestPathSelector::new()));
    let mut added = 0_usize;
    for (meta, conn) in paths {
      if meta.planes.contains(Plane::Data) && mp.add_path(meta, conn).is_ok() {
        added += 1;
        if added >= MAX_PATHS {
          break;
        }
      }
    }
    if added == 0 {
      return self.peer_map.borrow_mut().remove(&node);
    }
    self.peer_map.borrow_mut().insert(node, mp)
  }

  /// Hot-updates `node`'s `PlaneMask::DATA` paths against `metas` and newly dialed `fresh_conns`.
  pub fn sync_peer_paths(
    &self,
    node: NodeId,
    metas: &[PathMeta],
    fresh_conns: &[(SocketAddr, C)],
  ) -> usize {
    let data_metas = Self::filter_data_metas(metas);
    let Some(mp) = self.peer_map.borrow().get(&node).cloned() else {
      let pairs: Vec<_> = data_metas
        .into_iter()
        .filter_map(|m| {
          fresh_conns
            .iter()
            .find(|(a, _)| *a == m.addr)
            .map(|(_, c)| (m, c.clone()))
        })
        .collect();
      let cnt = pairs.len();
      let _ = self.add_peer_paths(node, pairs);
      return cnt;
    };
    for (addr, _) in fresh_conns {
      let _ = mp.remove_path(*addr);
    }
    let live_views = mp.slot_views(Plane::Data);
    let active_metas: Vec<PathMeta> = data_metas
      .into_iter()
      .filter(|m| {
        fresh_conns.iter().any(|(a, _)| *a == m.addr)
          || live_views.iter().any(|v| v.matches_healthy(m))
      })
      .collect();
    if active_metas.is_empty()
      || mp
        .sync_paths(&active_metas, |meta| {
          fresh_conns
            .iter()
            .find(|(a, _)| *a == meta.addr)
            .map(|(_, c)| c.clone())
            .ok_or(RpcErr::Closed)
        })
        .is_err()
    {
      self.peer_map.borrow_mut().remove(&node);
      return 0;
    }
    mp.path_count()
  }

  /// Returns `desired` `PlaneMask::DATA` paths missing a healthy slot on `node`.
  pub fn missing_peer_paths(&self, node: NodeId, desired: &[PathMeta]) -> Vec<PathMeta> {
    let data_metas = Self::filter_data_metas(desired);
    let Some(mp) = self.peer_map.borrow().get(&node).cloned() else {
      return data_metas;
    };
    if !mp.has_open_path(Plane::Data) {
      return data_metas;
    }
    let views = mp.slot_views(Plane::Data);
    data_metas
      .into_iter()
      .filter(|meta| !views.iter().any(|v| v.matches_healthy(meta)))
      .collect()
  }

  /// Returns live `PlaneMask::DATA` path slot views registered for `node`.
  pub fn peer_slot_views(&self, node: NodeId) -> Vec<PathSlotView> {
    self
      .peer_map
      .borrow()
      .get(&node)
      .map_or_else(Vec::new, |mp| mp.slot_views(Plane::Data))
  }

  /// Removes a peer client pool from the routing table (for drain/eviction).
  pub fn remove_peer(&self, node: NodeId) -> Option<Rc<MultiPathRpcClient<C>>> {
    self.peer_map.borrow_mut().remove(&node)
  }

  /// Returns `true` if `node` currently has a registered RPC client pool.
  pub fn has_peer(&self, node: NodeId) -> bool {
    self.peer_map.borrow().contains_key(&node)
  }

  /// Returns `true` if `node` currently has at least one live (non-circuit-open) `DATA` path.
  pub fn has_live_peer(&self, node: NodeId) -> bool {
    self
      .peer_map
      .borrow()
      .get(&node)
      .is_some_and(|mp| Self::peer_has_live_slot(mp))
  }

  /// Returns `true` if `node` currently has at least one open `DATA` path,
  /// even when its circuit breaker is temporarily open for half-open recovery.
  pub fn has_open_peer(&self, node: NodeId) -> bool {
    self
      .peer_map
      .borrow()
      .get(&node)
      .is_some_and(|mp| mp.has_open_path(Plane::Data))
  }

  /// Lists all node IDs currently in the peer connection map.
  pub fn peer_ids(&self) -> Vec<NodeId> {
    self.peer_map.borrow().keys().copied().collect()
  }

  fn peer_has_live_slot(mp: &MultiPathRpcClient<C>) -> bool {
    mp.has_open_path(Plane::Data)
      && mp
        .slot_views(Plane::Data)
        .iter()
        .any(|v| v.state != PathState::CircuitOpen)
  }

  pub(super) fn peer_client(&self, owner: NodeId) -> RouteResult<Rc<MultiPathRpcClient<C>>> {
    let mp = self.peer_map.borrow().get(&owner).cloned();
    let Some(mp) = mp else {
      return Err(route_transport_err(
        TransportKind::PeerMissing,
        "missing peer",
      ));
    };
    if !mp.has_open_path(Plane::Data) {
      self.evict_peer_if_same(owner, &mp);
      return Err(route_transport_err(
        TransportKind::PeerClosed,
        "peer connection closed",
      ));
    }
    Ok(mp)
  }

  pub(super) fn evict_peer_if_same(&self, owner: NodeId, failed: &Rc<MultiPathRpcClient<C>>) {
    let mut map = self.peer_map.borrow_mut();
    if map.get(&owner).is_some_and(|cur| Rc::ptr_eq(cur, failed)) {
      map.remove(&owner);
    }
  }

  pub(super) fn plan_for_peer(
    mp: &MultiPathRpcClient<C>,
    method_id: u32,
    read_only: bool,
  ) -> CallPlan {
    let plan = CallPlan::new(Plane::Data);
    if !read_only
      || matches!(
        method_id,
        M_POLL_CDC | M_TXN_GET_LEASED | M_TXN_BATCH_GET_LEASED | M_TXN_SCAN_LEASED
      )
    {
      return plan;
    }
    let views = mp.slot_views(Plane::Data);
    let mut live_nics = views
      .iter()
      .filter(|v| v.state != PathState::CircuitOpen)
      .map(|v| v.meta.nic_group);
    if let Some(first) = live_nics.next()
      && live_nics.any(|nic| nic != first)
    {
      return plan.with_mode(SchedMode::Hedged);
    }
    plan
  }

  pub(super) fn fast_failover_probe_budget(
    mp: &MultiPathRpcClient<C>,
    plan: CallPlan,
    method_id: u32,
    opts: &CallOpts,
    read_only: bool,
  ) -> Option<CallBudget> {
    if plan.mode != SchedMode::LowestRtt || (!read_only && opts.idem_key.is_none()) {
      return None;
    }
    // Exclude long-running scans, lock waits, CDC polls, and RPCs that trigger durable
    // `reserve_read` ceiling persistence (`read.guard`) so multipath probes never abort
    // in-flight `PublishGuard` writes at 55..180ms.
    if matches!(
      method_id,
      M_TXN_LOCK
        | M_POLL_CDC
        | M_SCAN
        | M_TXN_SCAN
        | M_TXN_SCAN_LEASED
        | M_READER_REGISTER
        | M_TXN_GET_LEASED
        | M_TXN_BATCH_GET_LEASED
        | M_TXN_MULTI_BATCH_GET
        | M_TXN_DELETE_RANGE
    ) {
      return None;
    }
    let outer_rem = opts.budget.and_then(CallBudget::remaining);
    if opts.budget.is_some() && outer_rem.is_none_or(|r| r <= Duration::from_millis(160)) {
      return None;
    }
    let views = mp.slot_views(Plane::Data);
    let mut live_cnt = 0_usize;
    let mut min_rtt_us = u32::MAX;
    let mut max_rtt_us = 0_u32;
    for v in &views {
      if v.state != PathState::CircuitOpen {
        live_cnt += 1;
        min_rtt_us = min_rtt_us.min(v.telemetry.srtt_us);
        max_rtt_us = max_rtt_us.max(v.telemetry.srtt_us);
      }
    }
    if live_cnt < 2 || min_rtt_us > 25_000 {
      return None;
    }
    let probe_ms = if max_rtt_us <= 25_000 {
      (55 * u64::try_from(live_cnt).unwrap_or(2)).min(140)
    } else {
      u64::from(max_rtt_us / 1_000)
        .saturating_mul(2)
        .saturating_add(55)
        .min(180)
    };
    let mut budget = CallBudget::from_timeout(Duration::from_millis(probe_ms));
    if let Some(outer) = opts.budget
      && let (Some(outer_ns), Some(probe_ns)) = (outer.deadline_ns(), budget.deadline_ns())
      && outer_ns < probe_ns
    {
      budget = outer;
    }
    Some(budget)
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
}
