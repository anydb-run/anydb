//! Stateless query gateway seed announcement, coverage check, and heartbeat loop.

use core::{result::Result as CoreResult, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_topo::{TopoSnapshot, to_wire_endpoint_li, to_wire_locality};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient};
use anydb_net::Shutdown;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KvErr, KvTxn};
use anydb_spi_type::{Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, offset_peer_addr};
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio::current_net_core;
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, select, sleep, timeout, try_spawn_local_in};
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainEndpoint;
#[cfg(not(feature = "quic-mtls"))]
use hio_rpc::RpcClient;
use hio_rpc::{CallOpts, RpcConn};
#[cfg(feature = "quic-mtls")]
use hio_rpc::{ConnRpcClient, PeerRpcConn};

#[cfg(not(feature = "quic-mtls"))]
use super::super::super::node_topo::bind_client_ep_for;
#[cfg(feature = "quic-mtls")]
use super::super::super::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};
use super::super::super::{
  bootstrap::ListenerHandle,
  kv_adapter::RemoteKvStore,
  node::resolve_net_class,
  node_topo::{
    M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, SVC_TOPO, WireAllocIncReq,
    WireAllocIncResp, WireAnnounceReq, WireHeartbeatReq, WireHeartbeatResp, WireSyncResp,
  },
  sched::BACKGROUND_GROUP,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

const QUERY_HB_INTERVAL: Duration = Duration::from_millis(400);
const QUERY_HB_TIMEOUT: Duration = Duration::from_millis(800);
const QUERY_GW_ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(20);
const QUERY_GW_CONNECT_TIMEOUT: Duration = Duration::from_millis(1_500);
const QUERY_GW_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const QUERY_GW_COVERAGE_TIMEOUT: Duration = Duration::from_secs(15);
const QUERY_GW_RETRY_INIT: Duration = Duration::from_millis(50);
const QUERY_GW_RETRY_MAX: Duration = Duration::from_millis(500);

#[cfg(feature = "quic-mtls")]
type SeedRpcClient = ConnRpcClient<PeerRpcConn<PlatDriver>>;
#[cfg(not(feature = "quic-mtls"))]
type SeedRpcClient = RpcClient<PlatDriver>;

fn push_unique_seed(out: &mut Vec<(SocketAddr, u16)>, addr: SocketAddr, port_offset: u16) {
  if !out.iter().any(|&(existing, _)| existing == addr) {
    out.push((addr, port_offset));
  }
}

fn collect_query_gateway_seeds(cfg: &DaemonCfg) -> (Vec<(SocketAddr, u16)>, bool, usize) {
  let mut probe_li = Vec::new();
  if !cfg.node.consensus_peer_li.is_empty() {
    for &(_, addr) in &cfg.node.consensus_peer_li {
      push_unique_seed(&mut probe_li, addr, 2);
    }
    return (probe_li, true, 0);
  }
  for &addr in &cfg.node.kv_peer_li {
    push_unique_seed(&mut probe_li, addr, 0);
  }
  let kv_len = probe_li.len();
  for &addr in &cfg.node.kv_peer_li {
    let witness = offset_peer_addr(addr, 2);
    push_unique_seed(&mut probe_li, witness, 2);
  }
  (probe_li, false, kv_len)
}

fn collect_snap_classes(snap: &TopoSnapshot) -> Vec<(SocketAddr, NetClass)> {
  let mut out = Vec::new();
  for member in &snap.member_li {
    for ep in &member.endpoint_li {
      out.push((ep.addr, ep.net_class));
    }
  }
  out
}

fn seed_net_class(
  addr: SocketAddr,
  port_offset: u16,
  cfg_endpoints: Option<&NodeEndpointSet>,
  snap_classes: &[(SocketAddr, NetClass)],
) -> NetClass {
  if let Some(&(_, nc)) = snap_classes.iter().find(|&&(ep_addr, _)| ep_addr == addr) {
    return nc;
  }
  if port_offset > 0
    && let Some(&(_, nc)) = snap_classes
      .iter()
      .find(|&&(ep_addr, _)| offset_peer_addr(ep_addr, port_offset) == addr)
  {
    return nc;
  }
  resolve_net_class(addr, cfg_endpoints, port_offset)
}

struct GatewaySeedPool {
  #[cfg(feature = "quic-mtls")]
  endpoint: PeerClientEndpoint<PlatDriver>,
  #[cfg(not(feature = "quic-mtls"))]
  ep4: Option<Rc<PlainEndpoint<PlatDriver>>>,
  #[cfg(not(feature = "quic-mtls"))]
  ep6: Option<Rc<PlainEndpoint<PlatDriver>>>,
  conn_li: Vec<Option<Rc<SeedRpcClient>>>,
  cfg_endpoints: Option<NodeEndpointSet>,
  snap_classes: Vec<(SocketAddr, NetClass)>,
}

impl GatewaySeedPool {
  fn new(
    seed_cnt: usize,
    core_idx: usize,
    peer_mtls: Option<&ResolvedPeerMtlsCfg>,
    cfg_endpoints: Option<NodeEndpointSet>,
    snap_classes: Vec<(SocketAddr, NetClass)>,
    connect_timeout: Duration,
  ) -> Result<Self> {
    #[cfg(feature = "quic-mtls")]
    {
      let mut transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
      transport.plain_cfg = transport.plain_cfg.with_handshake_timeout(connect_timeout);
      let ep_cfg = transport
        .endpoint_cfg
        .clone()
        .with_handshake_timeout(connect_timeout);
      transport = transport.with_endpoint_cfg(ep_cfg);
      Ok(Self {
        endpoint: PeerClientEndpoint::new(current_net_core(), transport),
        conn_li: vec![None; seed_cnt],
        cfg_endpoints,
        snap_classes,
      })
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      let _ = (core_idx, connect_timeout);
      if peer_mtls.is_some() {
        return Err(Error::Invalid(String::from(
          "peer_mtls requires the `quic-mtls` feature",
        )));
      }
      Ok(Self {
        ep4: None,
        ep6: None,
        conn_li: vec![None; seed_cnt],
        cfg_endpoints,
        snap_classes,
      })
    }
  }

  async fn get_or_connect(
    &mut self,
    idx: usize,
    addr: SocketAddr,
    port_offset: u16,
    core_idx: usize,
    connect_timeout: Duration,
  ) -> CoreResult<Rc<SeedRpcClient>, String> {
    if let Some(rpc) = self.conn_li[idx].as_ref()
      && !rpc.is_peer_draining()
      && !rpc.is_closed()
    {
      return Ok(Rc::clone(rpc));
    }
    self.conn_li[idx] = None;
    let net_class = seed_net_class(
      addr,
      port_offset,
      self.cfg_endpoints.as_ref(),
      &self.snap_classes,
    );
    #[cfg(feature = "quic-mtls")]
    {
      let _ = core_idx;
      match timeout(
        connect_timeout,
        self.endpoint.connect_addr(addr, net_class, true),
      )
      .await
      {
        Ok(Ok(conn)) => {
          let rpc = Rc::new(ConnRpcClient::new(conn));
          self.conn_li[idx] = Some(Rc::clone(&rpc));
          Ok(rpc)
        }
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(format!("connect to `{addr}` timed out")),
      }
    }
    #[cfg(not(feature = "quic-mtls"))]
    {
      if net_class == NetClass::Public {
        return Err(String::from(
          "NetClass::Public peer endpoints require the `quic-mtls` feature",
        ));
      }
      let slot = if addr.is_ipv6() {
        &mut self.ep6
      } else {
        &mut self.ep4
      };
      if slot.is_none() {
        let ep = bind_client_ep_for(core_idx, addr).map_err(|err| err.to_string())?;
        *slot = Some(ep);
      }
      let ep = slot
        .as_ref()
        .ok_or_else(|| String::from("gateway client endpoint missing"))?;
      match timeout(connect_timeout, ep.connect(addr)).await {
        Ok(Ok(conn)) => {
          let rpc = Rc::new(RpcClient::new(conn));
          self.conn_li[idx] = Some(Rc::clone(&rpc));
          Ok(rpc)
        }
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(format!("connect to `{addr}` timed out")),
      }
    }
  }

  fn invalidate(&mut self, idx: usize) {
    self.conn_li[idx] = None;
  }
}

enum GatewayCallOutcome<T> {
  Done(T),
  RetryNext(String),
  Fatal(Error),
}

async fn gateway_seed_call<Req, Resp, T, F>(
  pool: &mut GatewaySeedPool,
  target: (&[(SocketAddr, u16)], usize, usize),
  op: (u32, &str),
  req: &Req,
  stop: &Shutdown,
  mut map: F,
) -> Result<(usize, T)>
where
  Req: icode::Encode,
  Resp: for<'a> icode::Decode<'a>,
  F: FnMut(Resp) -> GatewayCallOutcome<T>,
{
  let (seed_li, core_idx, start_idx) = target;
  let (method_id, label) = op;
  let deadline = Instant::now() + QUERY_GW_ANNOUNCE_TIMEOUT;
  let mut backoff = ExpBackoff::from_duration(QUERY_GW_RETRY_INIT, QUERY_GW_RETRY_MAX).state();
  let mut last_err = String::from("no seeds reached");
  let len = seed_li.len();
  loop {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    for off in 0..len {
      let idx = (start_idx + off) % len;
      let (seed, port_offset) = seed_li[idx];
      let Ok(rpc) = pool
        .get_or_connect(idx, seed, port_offset, core_idx, QUERY_GW_CONNECT_TIMEOUT)
        .await
        .map_err(|err| last_err = err)
      else {
        continue;
      };
      let call = timeout(
        QUERY_GW_RPC_TIMEOUT,
        rpc.unary_with_opts::<Req, Resp>(
          SVC_TOPO,
          method_id,
          req,
          CallOpts::default().with_timeout(QUERY_GW_RPC_TIMEOUT),
        ),
      );
      match select(stop.wait(), call).await {
        Either::Left(()) => return Err(Error::Stopped),
        Either::Right(Ok(Ok(resp))) => match map(resp) {
          GatewayCallOutcome::Done(val) => return Ok((idx, val)),
          GatewayCallOutcome::RetryNext(err) => last_err = err,
          GatewayCallOutcome::Fatal(err) => return Err(err),
        },
        Either::Right(Ok(Err(err))) => {
          pool.invalidate(idx);
          last_err = err.to_string();
        }
        Either::Right(Err(_)) => {
          pool.invalidate(idx);
          last_err = format!("{label} RPC to `{seed}` timed out");
        }
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return Err(Error::Server(format!(
        "{label} failed across seeds: {last_err}"
      )));
    }
    let step = backoff.next_equal_jitter().min(rem);
    if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
      return Err(Error::Stopped);
    }
  }
}

/// Announces a stateless query gateway as a `QUERY` member and starts its heartbeat loop.
pub(super) async fn announce_query_gateway<S: KvLocalStore + 'static, C: RpcConn + 'static>(
  cfg: &DaemonCfg,
  spi_node: NodeId,
  core_idx: usize,
  client: &Rc<KvRpcClient<PlatDriver, S, C>>,
  stop: &Shutdown,
  handles: &mut Vec<ListenerHandle>,
) -> Result<()> {
  let (probe_li, explicit_consensus, kv_len) = collect_query_gateway_seeds(cfg);
  if probe_li.is_empty() {
    return Ok(());
  }
  let snap_classes = collect_snap_classes(&client.topo_snapshot());
  #[cfg(not(feature = "quic-mtls"))]
  {
    let cfg_ep = cfg.dir_services.advertise_endpoint_li.as_ref();
    if cfg.dir_services.peer_mtls.is_some() {
      return Err(Error::Invalid(String::from(
        "peer_mtls requires the `quic-mtls` feature",
      )));
    }
    if probe_li.iter().any(|&(addr, offset)| {
      seed_net_class(addr, offset, cfg_ep, &snap_classes) == NetClass::Public
    }) {
      return Err(Error::Invalid(String::from(
        "NetClass::Public peer endpoints require the `quic-mtls` feature",
      )));
    }
  }
  let self_ep_li = match cfg
    .dir_services
    .effective_advertise_endpoints(cfg.node.peer_listen)?
  {
    Some(set) => set,
    None => NodeEndpointSet::from_addr(
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      NetClass::Private,
      PlaneMask::ALL,
    )
    .map_err(|err| Error::Invalid(format!("invalid query gateway endpoint: {err}")))?,
  };
  let (wire_endpoints, wire_locality) = (
    to_wire_endpoint_li(&self_ep_li),
    to_wire_locality(Locality::default()),
  );
  let now_ms = u64::try_from(
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis(),
  )
  .unwrap_or(u64::MAX);
  let alloc_req = WireAllocIncReq {
    id: spi_node.0,
    locality: wire_locality,
    endpoint_li: wire_endpoints.clone(),
    roles: NodeRoleMask::QUERY.raw(),
    ready_roles: NodeRoleMask::QUERY.raw(),
    active: true,
    now_ms,
  };
  let mut pool = GatewaySeedPool::new(
    probe_li.len(),
    core_idx,
    cfg.dir_services.peer_mtls.as_ref(),
    cfg.dir_services.advertise_endpoint_li.clone(),
    snap_classes.clone(),
    QUERY_GW_CONNECT_TIMEOUT,
  )?;
  let (winning_idx, incarnation) = gateway_seed_call(
    &mut pool,
    (&probe_li, core_idx, 0),
    (M_TOPO_ALLOC_INC, "query gateway incarnation allocation"),
    &alloc_req,
    stop,
    |resp: WireAllocIncResp| {
      if resp.ok {
        GatewayCallOutcome::Done(resp.incarnation)
      } else {
        GatewayCallOutcome::RetryNext(resp.err)
      }
    },
  )
  .await?;
  let announce_req = WireAnnounceReq {
    id: spi_node.0,
    incarnation,
    locality: wire_locality,
    endpoint_li: wire_endpoints,
    roles: NodeRoleMask::QUERY.raw(),
    ready_roles: NodeRoleMask::QUERY.raw(),
    active: true,
    grant_li: Vec::new(),
  };
  let (_, snap) = gateway_seed_call(
    &mut pool,
    (&probe_li, core_idx, winning_idx),
    (M_TOPO_ANNOUNCE, "query gateway announce"),
    &announce_req,
    stop,
    |resp: WireSyncResp| match resp {
      WireSyncResp::Snapshot { snap, .. } => match TopoSnapshot::from_wire(snap) {
        Ok(snap) => GatewayCallOutcome::Done(snap),
        Err(err) => GatewayCallOutcome::Fatal(Error::Server(format!(
          "invalid topo snapshot after gateway announce: {err}"
        ))),
      },
      WireSyncResp::Err { message } => GatewayCallOutcome::RetryNext(message),
      _ => GatewayCallOutcome::RetryNext(String::from("unexpected non-snapshot response")),
    },
  )
  .await?;
  let hb_classes = collect_snap_classes(&snap);
  let _ = client
    .install_snapshot(&snap)
    .map_err(|err| Error::Server(format!("KvRpcClient install_snapshot failed: {err}")))?;
  let hb_seeds = if explicit_consensus {
    probe_li
  } else if winning_idx < kv_len {
    probe_li[..kv_len].to_vec()
  } else {
    probe_li[kv_len..].to_vec()
  };
  handles.push(spawn_query_gateway_heartbeat(
    QueryGatewayHeartbeatCfg {
      node_id: spi_node.0,
      incarnation,
      seed_li: hb_seeds,
      core_idx,
      peer_mtls: cfg.dir_services.peer_mtls.clone(),
      cfg_endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
      snap_classes: hb_classes,
    },
    stop,
  )?);
  Ok(())
}

/// Waits for active storage nodes to install the announced query gateway into shard coverage rosters.
pub(super) async fn await_query_gateway_coverage(
  remote: &RemoteKvStore,
  stop: &Shutdown,
) -> Result<()> {
  let deadline = Instant::now() + QUERY_GW_COVERAGE_TIMEOUT;
  while !stop.hit() {
    let txn = remote.begin_txn(None).map_err(|err| {
      Error::Server(format!(
        "query gateway coverage probe begin_txn failed: {err}"
      ))
    })?;
    let probe = txn.get(&[0], None).await;
    let _ = txn.rollback().await;
    match probe {
      Ok(_) => return Ok(()),
      Err(
        err @ (KvErr::SnapshotTooOld
        | KvErr::Unavailable(_)
        | KvErr::LockTimeout
        | KvErr::Conflict
        | KvErr::StaleEpoch { .. }
        | KvErr::NotOwner { .. }
        | KvErr::KeyLocked),
      ) => {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(Error::Server(format!(
            "timed out waiting for query gateway coverage registration: {err}"
          )));
        }
        if matches!(
          select(stop.wait(), sleep(Duration::from_millis(25).min(rem))).await,
          Either::Left(())
        ) {
          return Ok(());
        }
      }
      Err(err) => {
        return Err(Error::Server(format!(
          "query gateway coverage probe failed: {err}"
        )));
      }
    }
  }
  Ok(())
}

/// Spawns the periodic remote safe-point reporting loop for a standalone query gateway.
#[cfg(feature = "role-kv")]
pub(super) fn spawn_query_gateway_safepoint(
  cfg: &DaemonCfg,
  remote: &RemoteKvStore,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  super::super::safepoint::spawn_query_safepoint_loop(
    cfg,
    super::super::super::kv_adapter::NodeKvBackend::remote(remote.clone()),
    remote.clone(),
    stop,
  )
}

#[cfg(not(feature = "role-kv"))]
pub(super) fn spawn_query_gateway_safepoint(
  cfg: &DaemonCfg,
  remote: &RemoteKvStore,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  query_safepoint::spawn_query_safepoint_loop(
    cfg,
    super::super::super::kv_adapter::NodeKvBackend::remote(remote.clone()),
    remote.clone(),
    stop,
  )
}

#[cfg(not(feature = "role-kv"))]
mod query_safepoint {
  use core::time::Duration;
  use std::time::Instant;

  use anydb_base::TimeoutBudget;
  use anydb_kv_rpc::{KvCoverageMember, KvMemberSafeReportReq, KvRpcErr};
  use anydb_net::Shutdown;
  use anydb_spi_kv::scan_gc_lease_floor;
  use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, ShardId, tso_to_hlc_u64};
  use hio_exec::{Either, select, sleep, try_spawn_local_in, try_wall_clock_ms};
  use ihash::{HashMap, HashMapExt};

  use super::super::super::super::{
    bootstrap::ListenerHandle,
    kv_adapter::{NodeKvBackend, RemoteKvStore},
    sched::BACKGROUND_GROUP,
  };
  use crate::{
    config::DaemonCfg,
    error::{Error, Result},
  };

  async fn drive_round(
    backend: &NodeKvBackend,
    remote: &RemoteKvStore,
    now_wall_ms: u64,
    cache: &mut HashMap<(ShardId, Epoch), u64>,
  ) -> Result<()> {
    let deadline = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(5_000)),
      None,
      None,
    )
    .effective_deadline_checked()
    .map(|dl| dl.unwrap_or(DeadlineMs(u64::MAX)))
    .map_err(|err| Error::Server(format!("safe-point round deadline unavailable: {err}")))?;
    let now_ms = remote
      .refresh_now()
      .map_err(|err| Error::Server(format!("safe-point monotonic clock unavailable: {err}")))?;
    let (self_node, cnt) = (remote.client.self_node(), remote.client.shard_count());
    let mut has_live = false;
    for sid in 0..cnt {
      let Ok(t) = remote.client.route_shard(ShardId(u64::from(sid)), now_ms) else {
        return Ok(());
      };
      if t.shard_epoch.is_none() {
        return Ok(());
      }
      has_live |= !t.is_local && t.owner != self_node && remote.client.has_live_peer(t.owner);
    }
    if cnt == 0 || !has_live {
      return Ok(());
    }
    let budget = remote
      .client
      .call_budget(Some(deadline))
      .map_err(|err| Error::Server(format!("safe-point call budget unavailable: {err}")))?;
    let Some(ts) = scan_gc_lease_floor(backend, now_wall_ms, deadline)
      .await
      .map_err(|err| Error::Server(format!("SYS_GC_LEASE floor read failed: {err}")))?
    else {
      return Ok(());
    };
    let ceiling = tso_to_hlc_u64(ts);
    if ts == 0 || ceiling == HlcTs::ZERO {
      return Ok(());
    }
    let member = KvCoverageMember {
      node_id: self_node.0,
      core_id: 0,
      keyspace_id: 0,
    };
    for sid in 0..cnt {
      if budget.is_expired() {
        break;
      }
      let shard = ShardId(u64::from(sid));
      let Ok(target) = remote.client.route_shard(shard, now_ms) else {
        continue;
      };
      if target.is_local || target.owner == self_node || !remote.client.has_live_peer(target.owner)
      {
        continue;
      }
      let Some(epoch) = target.shard_epoch else {
        continue;
      };
      let key = (shard, epoch);
      let mut req = KvMemberSafeReportReq {
        wire_ver: 0,
        shard_id: shard.0,
        epoch: Some(epoch.0),
        member,
        coverage_ver: cache.get(&key).copied().unwrap_or(1),
        has_oldest_active: false,
        oldest_active_ms: 0,
        oldest_active_log: 0,
        safe_upper_ms: ceiling.physical_ms,
        safe_upper_log: ceiling.logical,
        ttl_ms: 60_000,
      };
      for attempt in 0..2 {
        let res = remote
          .client
          .reader_report_safe_with_budget(target, req, budget)
          .await;
        match res {
          Ok(r) if r.accepted => {
            if r.coverage_ver > 0 {
              cache.retain(|(s, e), _| *s != shard || *e == epoch);
              cache.insert(key, r.coverage_ver);
            }
            break;
          }
          Ok(r) if r.coverage_ver > 0 && r.coverage_ver != req.coverage_ver => {
            cache.retain(|(s, e), _| *s != shard || *e == epoch);
            cache.insert(key, r.coverage_ver);
            if attempt == 0 && !budget.is_expired() {
              req.coverage_ver = r.coverage_ver;
              continue;
            }
            break;
          }
          Ok(_) => break,
          Err(err) => {
            if matches!(err, KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotHeld(_)) {
              cache.remove(&key);
            }
            break;
          }
        }
      }
    }
    Ok(())
  }

  pub(super) fn spawn_query_safepoint_loop(
    cfg: &DaemonCfg,
    backend: NodeKvBackend,
    remote: RemoteKvStore,
    stop: &Shutdown,
  ) -> Result<ListenerHandle> {
    let poll = Duration::from_millis(cfg.node.compact_poll_ms.max(15_000));
    let stop_wait = stop.clone();
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let mut cache = HashMap::new();
      while !stop_wait.hit() {
        if let Ok(now_wall_ms) = try_wall_clock_ms() {
          let round = drive_round(&backend, &remote, now_wall_ms, &mut cache);
          match select(stop_wait.wait(), round).await {
            Either::Left(()) => break,
            Either::Right(Err(err)) if !stop_wait.hit() => {
              log::warn!("anydbd: query safe-point coordinator failed: {err}");
            }
            Either::Right(_) => {}
          }
        }
        if matches!(
          select(stop_wait.wait(), sleep(poll)).await,
          Either::Left(())
        ) {
          break;
        }
      }
      Ok(())
    })
    .map_err(|err| {
      Error::Server(format!(
        "failed to spawn query safe-point coordinator: {err}"
      ))
    })
  }
}

struct QueryGatewayHeartbeatCfg {
  node_id: u64,
  incarnation: u64,
  seed_li: Vec<(SocketAddr, u16)>,
  core_idx: usize,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  cfg_endpoints: Option<NodeEndpointSet>,
  snap_classes: Vec<(SocketAddr, NetClass)>,
}

/// Runs a stop-aware periodic heartbeat for a query gateway across topology seeds.
fn spawn_query_gateway_heartbeat(
  cfg: QueryGatewayHeartbeatCfg,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let hb_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut pool = GatewaySeedPool::new(
      cfg.seed_li.len(),
      cfg.core_idx,
      cfg.peer_mtls.as_ref(),
      cfg.cfg_endpoints,
      cfg.snap_classes,
      QUERY_HB_TIMEOUT,
    )?;
    let mut cursor = 0_usize;
    while !hb_stop.hit() {
      let len = cfg.seed_li.len();
      let start = cursor % len.max(1);
      for off in 0..len {
        let idx = (start + off) % len;
        let (addr, port_offset) = cfg.seed_li[idx];
        let Ok(rpc) = pool
          .get_or_connect(idx, addr, port_offset, cfg.core_idx, QUERY_HB_TIMEOUT)
          .await
        else {
          continue;
        };
        let req = WireHeartbeatReq {
          node_id: cfg.node_id,
          incarnation: cfg.incarnation,
        };
        let call = rpc.unary_with_opts::<WireHeartbeatReq, WireHeartbeatResp>(
          SVC_TOPO,
          M_TOPO_HEARTBEAT,
          &req,
          CallOpts::default().with_timeout(QUERY_HB_TIMEOUT),
        );
        if matches!(timeout(QUERY_HB_TIMEOUT, call).await, Ok(Ok(resp)) if resp.ok) {
          cursor = idx;
        } else {
          pool.invalidate(idx);
        }
      }
      if matches!(
        select(hb_stop.wait(), sleep(QUERY_HB_INTERVAL)).await,
        Either::Left(())
      ) {
        break;
      }
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| {
    Error::Server(format!(
      "failed to spawn query gateway heartbeat loop: {err}"
    ))
  })
}
