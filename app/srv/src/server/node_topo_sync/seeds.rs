//! Seed connection pool, bounded seed retry helper, and topology mutation clients.

#[path = "seeds/dial.rs"]
mod dial;
#[path = "seeds/pool.rs"]
mod pool;
#[path = "seeds/retry.rs"]
mod retry;

#[cfg(feature = "role-kv")]
use core::{cell::RefCell, mem};
use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_topo::TopoSnapshot;
#[cfg(feature = "role-kv")]
use anydb_cluster_topo::{to_wire_endpoint_li, to_wire_locality};
#[cfg(feature = "role-kv")]
use anydb_net::Shutdown;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{NodeEndpointSet, NodeId};
#[cfg(feature = "role-kv")]
use dial::dial_seed_unary_client;
pub(in crate::server) use dial::ensure_plain_peer_mtls_addrs;
pub(super) use dial::{SeedRpcConn, SeedTargetDialer, dial_seed_target};
use hio::{PlatDriver, current_net_core};
use hio_ctrl::{ExpBackoff, KeyedCooldown};
#[cfg(feature = "role-kv")]
use hio_exec::{Deadline, timeout_at, try_spawn_local_in};
use hio_exec::{sleep, timeout, try_now_ns};
use hio_quic_plain::PlainEndpoint;
#[cfg(feature = "role-kv")]
use hio_rpc::CallOpts;
use hio_rpc::MultiPathRpcClient;
use ihash::{HashMap, HashMapExt};
pub(super) use pool::{
  FAIL_COOLDOWN, PROBE_CONNECT_TIMEOUT, SeedTarget, SeedTargetKey, SeedUnaryReq,
  build_or_update_mp, mp_has_live_control,
};
pub(super) use retry::SeedRetry;

use super::{SeedRpcCallErr, SeedTargetCall, TopoSeedPollSource, wire_to_sync_payload};
#[cfg(feature = "role-kv")]
use crate::server::node::resolve_net_class;
#[cfg(feature = "role-kv")]
use crate::server::node_topo::{
  M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_REDIRECT_GRANT, M_TOPO_REMOVE_GRANT_AT_EPOCH,
  M_TOPO_SHARD_OP, MemberUpdate, SVC_TOPO, TopoAnnounceReq, WireAllocIncReq, WireAllocIncResp,
  WireAnnounceReq, WireRedirectGrantReq, WireShardOpReq,
};
#[cfg(feature = "quic-mtls")]
use crate::server::peer_mtls::PeerClientEndpoint;
#[cfg(feature = "role-kv")]
use crate::server::{node::now_ms, sched::BACKGROUND_GROUP};
use crate::{
  error::{Error, Result},
  server::{
    node::{ephemeral_bind_for, plain_cfg},
    node_topo::{M_TOPO_SNAPSHOT, TopoSyncPayload, WireSnapReq, WireSyncResp},
  },
};

pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_millis(1_500);
const MIN_SEED_BUDGET_SHARE: Duration = Duration::from_secs(6);
const SNAPSHOT_FETCH_BUDGET: Duration = Duration::from_secs(15);
const SNAPSHOT_RPC_TIMEOUT: Duration = Duration::from_secs(3);

pub struct SeedConnCache {
  pub(super) peer_mtls: Option<ResolvedPeerMtlsCfg>,
  pub(super) endpoints: Option<NodeEndpointSet>,
  #[cfg(feature = "quic-mtls")]
  pub(super) peer_ep: Option<Rc<PeerClientEndpoint<PlatDriver>>>,
  #[cfg(not(feature = "quic-mtls"))]
  pub(super) v4_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  #[cfg(not(feature = "quic-mtls"))]
  pub(super) v6_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
  pub(super) mp_map: HashMap<SeedTargetKey, Rc<MultiPathRpcClient<SeedRpcConn>>>,
  pub(super) fail_until: KeyedCooldown<SocketAddr>,
  pub(super) active_idx: usize,
  pub(super) self_node: Option<NodeId>,
  pub(super) seed_node_map: HashMap<SocketAddr, (NodeId, bool)>,
  pub(super) latest_snap: Option<TopoSnapshot>,
}

impl SeedConnCache {
  pub fn new() -> Self {
    Self {
      peer_mtls: None,
      endpoints: None,
      #[cfg(feature = "quic-mtls")]
      peer_ep: None,
      #[cfg(not(feature = "quic-mtls"))]
      v4_ep: None,
      #[cfg(not(feature = "quic-mtls"))]
      v6_ep: None,
      mp_map: HashMap::new(),
      fail_until: KeyedCooldown::new(),
      active_idx: 0,
      self_node: None,
      seed_node_map: HashMap::new(),
      latest_snap: None,
    }
  }

  /// Configures mixed plaintext/mTLS peer credentials and endpoint classifications on this cache.
  #[must_use]
  pub(in crate::server) fn with_peer_mtls(
    mut self,
    peer_mtls: Option<ResolvedPeerMtlsCfg>,
    endpoints: Option<NodeEndpointSet>,
  ) -> Self {
    self.peer_mtls = peer_mtls;
    self.endpoints = endpoints;
    #[cfg(feature = "quic-mtls")]
    {
      self.peer_ep = None;
    }
    self.mp_map.clear();
    self
  }

  pub fn clear(&mut self) {
    self.mp_map.clear();
    self.fail_until.clear();
    #[cfg(feature = "quic-mtls")]
    {
      self.peer_ep = None;
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      self.v4_ep = None;
      self.v6_ep = None;
    }
    self.active_idx = 0;
  }
}

impl TopoSeedPollSource for SeedConnCache {
  type Target = SeedTarget;

  fn poll_seed_targets(&mut self, seed_addrs: &[SocketAddr]) -> Vec<SeedTarget> {
    self.resolve_seed_targets(seed_addrs)
  }

  fn poll_target_in_cooldown(&self, target: &SeedTarget, now_ns: u64) -> bool {
    self.target_in_cooldown(target, now_ns)
  }

  fn poll_target_has_live(&self, target: &SeedTarget) -> bool {
    self.has_live_target(target)
  }

  fn observe_poll_snapshot(&mut self, snap: &TopoSnapshot) {
    self.observe_snapshot(snap);
  }

  async fn call_seed_target(
    &mut self,
    target: &SeedTarget,
    call: SeedTargetCall<'_>,
  ) -> CoreResult<WireSyncResp, SeedRpcCallErr> {
    let conn_timeout = if call.req.wait_ms == 0 && call.wait_dur <= Duration::from_millis(250) {
      PROBE_CONNECT_TIMEOUT.min(call.wait_dur)
    } else {
      CONNECT_TIMEOUT
    };
    self
      .unary_target(
        target,
        SeedUnaryReq {
          core_idx: call.core_idx,
          method_id: call.method_id,
          req: call.req,
          conn_timeout,
          rpc_timeout: call.wait_dur,
        },
      )
      .await
  }
}

pub fn bind_client_ep_for(
  core_idx: usize,
  target: SocketAddr,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  PlainEndpoint::bind(
    current_net_core(),
    ephemeral_bind_for(target),
    plain_cfg(core_idx).with_accept_enabled(false),
  )
  .map(Rc::new)
  .map_err(|err| Error::Server(format!("kv client bind failed: {err}")))
}

#[cfg(not(feature = "quic-mtls"))]
pub(super) fn cached_ep_for(
  core_idx: usize,
  addr: SocketAddr,
  v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
  v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
  let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
  if let Some(ep) = slot {
    return Ok(Rc::clone(ep));
  }
  let ep = bind_client_ep_for(core_idx, addr)?;
  *slot = Some(Rc::clone(&ep));
  Ok(ep)
}

/// Fetches `(shard_count, TopoSnapshot)` from any responsive peer in `seed_addr_li`.
pub async fn fetch_snapshot_from_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
) -> Result<(u32, TopoSnapshot)> {
  fetch_snapshot_from_seeds_with_mtls(seed_addr_li, core_idx, None, None).await
}

/// Fetches `(shard_count, TopoSnapshot)` from any responsive peer in `seed_addr_li`,
/// honoring `peer_mtls` and `endpoints` (`NetClass::Private` -> Plain, `NetClass::Public` -> mTLS).
pub async fn fetch_snapshot_from_seeds_with_mtls(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<(u32, TopoSnapshot)> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(
      "kv_peer_li discovery seeds cannot be empty".into(),
    ));
  }
  ensure_plain_peer_mtls_addrs(seed_addr_li, 2, peer_mtls, endpoints)?;
  let mut cache = SeedConnCache::new().with_peer_mtls(peer_mtls.cloned(), endpoints.cloned());
  let targets = cache.resolve_seed_targets(seed_addr_li);
  let mut last_err = String::from("no kv peer seeds tried");
  let req = WireSnapReq {
    min_ver: 0,
    wait_ms: 0,
  };
  let deadline = Instant::now() + SNAPSHOT_FETCH_BUDGET;
  let mut backoff =
    ExpBackoff::from_duration(Duration::from_millis(100), Duration::from_millis(300)).state();
  loop {
    cache.fail_until.clear();
    for target in &targets {
      let rem = deadline.saturating_duration_since(Instant::now());
      if rem.is_zero() {
        break;
      }
      let call = SeedUnaryReq {
        core_idx,
        method_id: M_TOPO_SNAPSHOT,
        req: &req,
        conn_timeout: CONNECT_TIMEOUT.min(rem),
        rpc_timeout: SNAPSHOT_RPC_TIMEOUT.min(rem),
      };
      match timeout(
        rem,
        cache.unary_target::<WireSnapReq, WireSyncResp>(target, call),
      )
      .await
      {
        Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
          Ok(TopoSyncPayload::Snapshot {
            shard_count, snap, ..
          }) if shard_count > 0 => return Ok((shard_count, snap)),
          Ok(_) => last_err = String::from("peer has no authoritative shard topology yet"),
          Err(err) => last_err = err,
        },
        Ok(Err(SeedRpcCallErr::Fatal(err))) => return Err(err),
        Ok(Err(SeedRpcCallErr::Retry(err, _))) => last_err = err,
        Err(_) => {
          cache.invalidate_target(target);
          if last_err == "no kv peer seeds tried" {
            last_err = String::from("kv topology discovery timed out");
          }
          break;
        }
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      break;
    }
    sleep(backoff.next_equal_jitter().min(rem)).await;
  }
  Err(Error::Server(format!(
    "kv topology discovery failed across seeds: {last_err}"
  )))
}

/// Outcome of one seed unary RPC attempt inside [`send_seed_unary`].
pub(super) enum SeedRpcOutcome<T> {
  /// RPC succeeded with the mapped value.
  Done(T),
  /// Retry the next seed while keeping the current connection healthy.
  RetryNextKeepConn(String),
  /// Retry the next seed after invalidating the current connection.
  RetryNextInvalidate(String),
  /// Stop immediately and surface this error.
  Fatal(Error),
}

/// RPC metadata for one seed unary attempt.
pub(super) struct SeedUnarySpec<'a> {
  pub(super) method_id: u32,
  pub(super) label: &'a str,
  pub(super) conn_timeout: Duration,
  pub(super) rpc_timeout: Duration,
  pub(super) initial_err: &'a str,
  /// When set, each remaining seed gets an equal share of the remaining attempt budget.
  pub(super) total_budget: Option<Duration>,
}

/// Sends one unary `SVC_TOPO` request across seeds with active-index rotation,
/// multi-path `CONTROL` endpoint failover, cooldowns, and connection invalidation.
pub(super) async fn send_seed_unary<Req, Resp, T, F>(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &Req,
  spec: SeedUnarySpec<'_>,
  map: F,
) -> Result<T>
where
  Req: icode::Encode,
  Resp: for<'a> icode::Decode<'a>,
  F: Fn(Resp) -> SeedRpcOutcome<T>,
{
  let SeedUnarySpec {
    method_id,
    label,
    conn_timeout,
    rpc_timeout,
    initial_err,
    total_budget,
  } = spec;
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(format!(
      "seed_addr_li cannot be empty for {label}"
    )));
  }
  ensure_plain_peer_mtls_addrs(
    seed_addr_li,
    2,
    cache.peer_mtls.as_ref(),
    cache.endpoints.as_ref(),
  )?;
  let targets = cache.resolve_seed_targets(seed_addr_li);
  if targets.is_empty() {
    return Err(Error::Invalid(format!(
      "seed_addr_li resolved no control endpoints for {label}"
    )));
  }
  let (len, now_ns, mut last_err, mut tried_any) = (
    targets.len(),
    try_now_ns().unwrap_or_default(),
    String::from(initial_err),
    false,
  );
  let start = cache.active_idx % len;
  let budget_end = total_budget.map(|budget| Instant::now() + budget);
  for off in 0..len {
    let idx = (start + off) % len;
    let target = &targets[idx];
    if cache.target_in_cooldown(target, now_ns) && (off + 1 < len || tried_any) {
      continue;
    }
    tried_any = true;
    let (conn_timeout, rpc_timeout, target_budget) = match budget_end {
      Some(end) => {
        let rem = end.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          break;
        }
        let share = (rem / (len - off).max(1) as u32)
          .max(MIN_SEED_BUDGET_SHARE)
          .min(rem);
        let rpc = rpc_timeout.min(share);
        (conn_timeout.min(rpc), rpc, Some(share))
      }
      None => (conn_timeout, rpc_timeout, None),
    };
    let call = SeedUnaryReq {
      core_idx,
      method_id,
      req,
      conn_timeout,
      rpc_timeout,
    };
    let outcome = match target_budget {
      Some(limit) => match timeout(limit, cache.unary_target::<Req, Resp>(target, call)).await {
        Ok(res) => res,
        Err(_) => {
          cache.invalidate_target(target);
          Err(SeedRpcCallErr::Retry(
            String::from("seed RPC timed out"),
            true,
          ))
        }
      },
      None => cache.unary_target::<Req, Resp>(target, call).await,
    };
    let outcome = match outcome {
      Ok(resp) => map(resp),
      Err(SeedRpcCallErr::Fatal(err)) => return Err(err),
      Err(SeedRpcCallErr::Retry(err, already_retired)) => {
        if !already_retired {
          cache.invalidate_target(target);
        }
        SeedRpcOutcome::RetryNextKeepConn(err)
      }
    };
    match outcome {
      SeedRpcOutcome::Done(value) => {
        cache.active_idx = idx;
        return Ok(value);
      }
      SeedRpcOutcome::RetryNextKeepConn(err) => {
        cache.active_idx = (idx + 1) % len;
        last_err = err;
      }
      SeedRpcOutcome::RetryNextInvalidate(err) => {
        cache.invalidate_target(target);
        cache.active_idx = (idx + 1) % len;
        last_err = err;
      }
      SeedRpcOutcome::Fatal(err) => return Err(err),
    }
  }
  Err(Error::Server(last_err))
}

#[cfg(feature = "role-kv")]
pub async fn allocate_incarnation_from_seeds_with_mtls(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  update: &MemberUpdate,
  stop: &Shutdown,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<(u64, u32, TopoSnapshot)> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(
      "seed_addr_li cannot be empty for incarnation allocation".into(),
    ));
  }
  ensure_plain_peer_mtls_addrs(seed_addr_li, 2, peer_mtls, endpoints)?;
  let req = WireAllocIncReq {
    id: update.id.0,
    locality: to_wire_locality(update.locality),
    endpoint_li: to_wire_endpoint_li(&update.endpoint_li),
    roles: update.roles.raw(),
    ready_roles: update.ready_roles.raw(),
    active: update.active,
    now_ms: now_ms(),
  };
  let (mut cache, mut retry) = (
    SeedConnCache::new().with_peer_mtls(peer_mtls.cloned(), endpoints.cloned()),
    SeedRetry::new(Duration::from_secs(60)),
  );
  cache.set_self_node(update.id);
  loop {
    cache.fail_until.clear();
    let attempt_budget = retry.remaining();
    let fut = async {
      let res = send_seed_unary(
        &mut cache,
        seed_addr_li,
        core_idx,
        &req,
        SeedUnarySpec {
          method_id: M_TOPO_ALLOC_INC,
          label: "allocate incarnation",
          conn_timeout: CONNECT_TIMEOUT,
          rpc_timeout: Duration::from_secs(12),
          initial_err: "no topology seeds reached",
          total_budget: Some(attempt_budget),
        },
        |resp: WireAllocIncResp| -> SeedRpcOutcome<(u64, u32, TopoSnapshot)> {
          match resp {
            WireAllocIncResp {
              ok: true,
              incarnation: inc,
              shard_count: sc,
              snap: Some(wire_snap),
              ..
            } => match TopoSnapshot::from_wire(wire_snap) {
              Ok(snap) => SeedRpcOutcome::Done((inc, sc, snap)),
              Err(err) => SeedRpcOutcome::Fatal(Error::Server(format!(
                "invalid topo snapshot after alloc_inc: {err}"
              ))),
            },
            WireAllocIncResp { ok: true, .. } => SeedRpcOutcome::RetryNextKeepConn(String::from(
              "alloc_inc succeeded without topology snapshot",
            )),
            WireAllocIncResp { err, .. } => SeedRpcOutcome::RetryNextKeepConn(err),
          }
        },
      )
      .await
      .map_err(|err| match err {
        Error::Server(msg) => {
          Error::Server(format!("allocate incarnation failed across seeds: {msg}"))
        }
        other => other,
      })?;
      cache.observe_snapshot(&res.2);
      Ok(res)
    };
    if let Some(res) = retry.step("incarnation allocation", stop, fut).await? {
      return Ok(res);
    }
  }
}

#[cfg(feature = "role-kv")]
async fn send_topo_mutation_to_seeds<Req: icode::Encode>(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &Req,
  meta: (u32, &str, Duration, Duration),
) -> Result<(u32, TopoSnapshot)> {
  let (method_id, label, conn_timeout, rpc_timeout) = meta;
  let scope = format!("topo {label}");
  let res = send_seed_unary(
    cache,
    seed_addr_li,
    core_idx,
    req,
    SeedUnarySpec {
      method_id,
      label: &scope,
      conn_timeout,
      rpc_timeout,
      initial_err: "no kv peer seeds reached",
      total_budget: None,
    },
    |wire: WireSyncResp| match wire_to_sync_payload(wire) {
      Ok(TopoSyncPayload::Snapshot {
        shard_count, snap, ..
      }) => SeedRpcOutcome::Done((shard_count, snap)),
      Ok(_) => {
        SeedRpcOutcome::RetryNextKeepConn(format!("unexpected non-snapshot response for {label}"))
      }
      Err(err) => SeedRpcOutcome::RetryNextKeepConn(err),
    },
  )
  .await
  .map_err(|err| match err {
    Error::Server(msg) => Error::Server(format!("{scope} failed: {msg}")),
    other => other,
  })?;
  cache.observe_snapshot(&res.1);
  Ok(res)
}

#[cfg(feature = "role-kv")]
fn encode_announce_wire(req: &TopoAnnounceReq) -> WireAnnounceReq {
  WireAnnounceReq {
    id: req.node_id,
    incarnation: req.incarnation,
    locality: to_wire_locality(req.locality),
    endpoint_li: to_wire_endpoint_li(&req.endpoint_li),
    roles: req.role_bits,
    ready_roles: req.ready_role_bits,
    active: req.active,
    grant_li: req.shard_li.clone(),
  }
}

#[cfg(feature = "role-kv")]
pub async fn announce_to_seeds_with_mtls(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &TopoAnnounceReq,
  stop: &Shutdown,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
) -> Result<(u32, TopoSnapshot)> {
  ensure_plain_peer_mtls_addrs(seed_addr_li, 2, peer_mtls, endpoints)?;
  let wire_req = encode_announce_wire(req);
  let (mut cache, mut retry) = (
    SeedConnCache::new().with_peer_mtls(peer_mtls.cloned(), endpoints.cloned()),
    SeedRetry::new(Duration::from_secs(20)),
  );
  cache.set_self_node(NodeId(req.node_id));
  loop {
    cache.fail_until.clear();
    let fut = send_topo_mutation_to_seeds(
      &mut cache,
      seed_addr_li,
      core_idx,
      &wire_req,
      (
        M_TOPO_ANNOUNCE,
        "announce",
        CONNECT_TIMEOUT,
        Duration::from_secs(5),
      ),
    );
    if let Some(res) = retry.step("announce", stop, fut).await? {
      return Ok(res);
    }
  }
}

/// Broadcasts one bounded non-active drain announcement concurrently across seeds on shutdown,
/// retrying transient leader-election windows until a seed commits or the deadline expires.
#[cfg(feature = "role-kv")]
pub(in crate::server) async fn announce_drain_to_seeds(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &TopoAnnounceReq,
) -> Result<(u32, TopoSnapshot)> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(
      "seed_addr_li cannot be empty for drain_announce".into(),
    ));
  }
  ensure_plain_peer_mtls_addrs(
    seed_addr_li,
    2,
    cache.peer_mtls.as_ref(),
    cache.endpoints.as_ref(),
  )?;
  const DRAIN_CONN_TIMEOUT: Duration = Duration::from_millis(250);
  const DRAIN_RPC_TIMEOUT: Duration = Duration::from_millis(600);
  const DRAIN_RETRY_BACKOFF: Duration = Duration::from_millis(120);
  cache.set_self_node(NodeId(req.node_id));
  let target_addrs = cache.all_control_addrs(seed_addr_li);
  let total_budget = Duration::from_millis(if target_addrs.len() > 1 { 2_400 } else { 900 });
  let deadline = Deadline::Instant(Instant::now() + total_budget);
  let wire_req = encode_announce_wire(req);
  let mut last_err = String::from("no kv peer seeds reached");
  loop {
    let results = Rc::new(RefCell::new(Vec::with_capacity(target_addrs.len())));
    let mut handles = Vec::with_capacity(target_addrs.len());
    for &addr in &target_addrs {
      let nc = resolve_net_class(addr, cache.endpoints.as_ref(), 2);
      let dialer = match cache.prepare_single_dialer(core_idx, addr, nc) {
        Ok(dialer) => dialer,
        Err(err @ Error::Invalid(_)) => return Err(err),
        Err(err) => {
          last_err = err.to_string();
          continue;
        }
      };
      let req_owned = wire_req.clone();
      let res_out = Rc::clone(&results);
      if let Ok(h) = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let outcome = async {
          let rpc = dial_seed_unary_client(dialer, addr, nc, deadline, DRAIN_CONN_TIMEOUT).await?;
          let wire = timeout_at(
            deadline,
            timeout(
              DRAIN_RPC_TIMEOUT,
              rpc.unary_with_opts::<WireAnnounceReq, WireSyncResp>(
                SVC_TOPO,
                M_TOPO_ANNOUNCE,
                &req_owned,
                CallOpts::default().with_timeout(DRAIN_RPC_TIMEOUT),
              ),
            ),
          )
          .await
          .map_err(|_| format!("topo drain_announce `{addr}` budget elapsed"))?
          .map_err(|_| format!("topo drain_announce RPC to `{addr}` timed out"))?
          .map_err(|e| e.to_string())?;
          match wire_to_sync_payload(wire)? {
            TopoSyncPayload::Snapshot {
              shard_count, snap, ..
            } => Ok((shard_count, snap)),
            _ => Err(String::from(
              "unexpected non-snapshot response for drain_announce",
            )),
          }
        }
        .await;
        res_out.borrow_mut().push(outcome);
        Ok::<(), Error>(())
      }) {
        handles.push(h);
      }
    }
    for h in handles {
      let _ = h.await;
    }
    let mut best: Option<(u32, TopoSnapshot)> = None;
    let mut any_rpc_reached = false;
    for outcome in mem::take(&mut *results.borrow_mut()) {
      match outcome {
        Ok((sc, snap)) => {
          let replace = best
            .as_ref()
            .is_none_or(|(_, prev)| snap.ver.0 > prev.ver.0);
          if replace {
            best = Some((sc, snap));
          }
        }
        Err(err) => {
          if !err.starts_with("connect `") {
            any_rpc_reached = true;
          }
          last_err = err;
        }
      }
    }
    if let Some(res) = best {
      cache.observe_snapshot(&res.1);
      return Ok(res);
    }
    if !any_rpc_reached {
      break;
    }
    let rem = match deadline {
      Deadline::Instant(t) => t.saturating_duration_since(Instant::now()),
      _ => Duration::ZERO,
    };
    if rem.is_zero() {
      break;
    }
    sleep(DRAIN_RETRY_BACKOFF.min(rem)).await;
  }
  Err(Error::Server(format!(
    "topo drain_announce failed: {last_err}"
  )))
}

/// Atomically redirects a drained shard grant to a live successor through Witness consensus.
#[cfg(feature = "role-kv")]
pub(in super::super) async fn sync_shard_redirect_to_seeds_cached(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  grant: (u64, u64, u64),
  target_owner: u64,
) -> Result<(u32, TopoSnapshot)> {
  let req = WireRedirectGrantReq {
    shard_id: grant.0,
    owner: grant.1,
    epoch: grant.2,
    target_owner,
  };
  let rt = Duration::from_secs(if seed_addr_li.len() > 1 { 3 } else { 5 });
  send_topo_mutation_to_seeds(
    cache,
    seed_addr_li,
    core_idx,
    &req,
    (M_TOPO_REDIRECT_GRANT, "shard redirect", CONNECT_TIMEOUT, rt),
  )
  .await
}

/// Submits an authoritative shard grant or clear through Witness consensus using a persistent [`SeedConnCache`] (`IF143`).
#[cfg(feature = "role-kv")]
pub(in super::super) async fn sync_shard_grant_to_seeds_cached(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  grant: (u64, u64, u64),
  remove: bool,
) -> Result<(u32, TopoSnapshot)> {
  let req = WireShardOpReq {
    shard_id: grant.0,
    owner: grant.1,
    epoch: grant.2,
    remove,
  };
  let rt = Duration::from_secs(if seed_addr_li.len() > 1 { 3 } else { 5 });
  let method = if remove {
    M_TOPO_REMOVE_GRANT_AT_EPOCH
  } else {
    M_TOPO_SHARD_OP
  };
  send_topo_mutation_to_seeds(
    cache,
    seed_addr_li,
    core_idx,
    &req,
    (method, "shard op", CONNECT_TIMEOUT, rt),
  )
  .await
}
