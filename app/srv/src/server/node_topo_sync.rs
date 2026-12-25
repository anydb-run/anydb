//! Seed discovery, persistent connection reuse, peer-pool sync, and composite peer RPC (`IF89` + `IF186`).

use anydb_cluster_topo::TopoDelta;
use hio::PlatDriver;
use hio_quic_plain::PlainStream;
use hio_rpc::{MsgKind, RpcFrame, RpcResult, write_frame};

use super::node_topo::{
  SYNC_STATUS_DELTAS, SYNC_STATUS_ERR, SYNC_STATUS_SNAPSHOT, SYNC_STATUS_UNCHANGED, SVC_TOPO,
  TopoSyncPayload, WireSyncResp,
};
use crate::error::Result;

pub(super) fn sync_payload_to_wire(payload: Result<TopoSyncPayload>) -> WireSyncResp {
  match payload {
    Ok(TopoSyncPayload::Unchanged { ver, shard_count }) => (SYNC_STATUS_UNCHANGED, ver, shard_count, Vec::new(), Vec::new(), String::new()),
    Ok(TopoSyncPayload::Deltas { ver, shard_count, delta_li }) => (SYNC_STATUS_DELTAS, ver, shard_count, delta_li.iter().map(TopoDelta::encode).collect(), Vec::new(), String::new()),
    Ok(TopoSyncPayload::Snapshot { ver, shard_count, snap }) => (SYNC_STATUS_SNAPSHOT, ver, shard_count, Vec::new(), snap.encode(), String::new()),
    Err(err) => (SYNC_STATUS_ERR, 0, 0, Vec::new(), Vec::new(), err.to_string()),
  }
}

pub(super) async fn write_topo_frame(stream: &mut PlainStream<PlatDriver>, method_id: u32, payload: Vec<u8>) -> RpcResult<()> {
  write_frame(stream, &RpcFrame::new(MsgKind::RespOk, SVC_TOPO, method_id, payload), true).await
}

#[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
mod sync_impl {
  use core::{cell::RefCell, future::{Future, pending, poll_fn}, pin::Pin, result::Result as CoreResult, task::Poll, time::Duration};
  use std::{mem, net::{IpAddr, Ipv4Addr, SocketAddr}, rc::Rc, time::Instant};

  use anydb_cluster_route::ClusterRouter;
  use anydb_cluster_topo::{ApplyOutcome, TopoDelta, TopoSnapshot, TopoView};
  #[cfg(feature = "role-kv")]
  use anydb_cluster_topo::encode_endpoint_set;
  use anydb_kv_rpc::{KvLocalStore, KvRpcClient, KvRpcHandler};
  use anydb_net::Shutdown;
  use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
  use anydb_spi_type::{Epoch, NodeId, PlaneMask, ShardId, TopoVer};
  use hio::{Either, PlatDriver, current_net_core, select, time::{sleep, timeout}, try_spawn_local_in};
  use hio_chan::{MAsyncTx, mpmc};
  use hio_exec::{Deadline, timeout_at};
  use hio_quic_plain::{PlainEndpoint, PlainStream};
  use hio_rpc::{CallCtx, CallOpts, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, decode_msg, encode_msg, send_err};
  use ihash::{HashMap, HashMapExt};

  use super::super::{
    bootstrap::ListenerHandle,
    kv_adapter::NodeLocalKv,
    node::{ephemeral_bind_for, plain_cfg},
    node_topo::{
      ERR_TOPO_BAD_REQ, ERR_TOPO_UNAVAILABLE, LIFECYCLE_BEGIN_DRAIN, LIFECYCLE_MARK_DOWN, LIFECYCLE_REMOVE_GRANT, LIFECYCLE_SET_SHARD_COUNT,
      LIFECYCLE_UPSERT_GRANT, M_SHARD_ACQUIRE, M_SHARD_DRAIN, M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE,
      M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, M_TOPO_UPDATE_ENDPOINTS, M_TOPO_WAIT_UPDATE, MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord,
      SYNC_STATUS_DELTAS, SYNC_STATUS_SNAPSHOT, SYNC_STATUS_UNCHANGED, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
      TopoSyncPayload, WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireHeartbeatReq, WireHeartbeatResp, WireLifecycleReq,
      WireShardGrant, WireShardOpReq, WireSnapReq, WireSyncResp, WireUpdateEndpointsReq, decode_wire_net,
    },
    node_topo_sync::{sync_payload_to_wire, write_topo_frame},
    node_witness::cluster_spi_node_id,
    sched::BACKGROUND_GROUP,
  };
  use crate::error::{Error, Result};

  fn wire_to_sync_payload(resp: WireSyncResp) -> CoreResult<TopoSyncPayload, String> {
    let (status, ver, shard_count, delta_byte_li, snap_bytes, err) = resp;
    match status {
      SYNC_STATUS_UNCHANGED => Ok(TopoSyncPayload::Unchanged { ver, shard_count }),
      SYNC_STATUS_DELTAS => {
        let mut delta_li = Vec::with_capacity(delta_byte_li.len());
        for raw in delta_byte_li {
          delta_li.push(TopoDelta::decode(&raw).map_err(|e| e.to_string())?);
        }
        Ok(TopoSyncPayload::Deltas { ver, shard_count, delta_li })
      }
      SYNC_STATUS_SNAPSHOT => Ok(TopoSyncPayload::Snapshot {
        ver, shard_count, snap: TopoSnapshot::decode(&snap_bytes).map_err(|e| e.to_string())?,
      }),
      _ => Err(if err.is_empty() { String::from("topology error") } else { err }),
    }
  }

  const BASE_RETRY_BACKOFF_MS: u64 = 100;
  const MAX_RETRY_BACKOFF_MS: u64 = 500;
  const LONG_POLL_WAIT_MS: u64 = 500;
  const CONNECT_TIMEOUT: Duration = Duration::from_millis(1_500);
  const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(400);
  const HEARTBEAT_RPC_TIMEOUT: Duration = Duration::from_millis(500);
  const HEARTBEAT_FAIL_COOLDOWN: Duration = Duration::from_millis(1_200);
  const PEER_CONNECT_COOLDOWN: Duration = Duration::from_millis(500);

  type HbOut = (SocketAddr, Option<Rc<RpcClient<PlatDriver>>>, bool);
  type HbFut<'a> = Pin<Box<dyn Future<Output = HbOut> + 'a>>;

  async fn join_hb_futs(fut_li: Vec<HbFut<'_>>) -> Vec<HbOut> {
    let (len, mut done) = (fut_li.len(), 0_usize);
    let mut slot_li: Vec<Option<HbFut<'_>>> = fut_li.into_iter().map(Some).collect();
    let mut out_li: Vec<Option<HbOut>> = (0..len).map(|_| None).collect();
    poll_fn(|cx| {
      for (i, slot) in slot_li.iter_mut().enumerate() {
        if let Some(fut) = slot.as_mut() && let Poll::Ready(v) = fut.as_mut().poll(cx) {
          out_li[i] = Some(v); *slot = None; done += 1;
        }
      }
      if done == len { Poll::Ready(()) } else { Poll::Pending }
    }).await;
    out_li.into_iter().flatten().collect()
  }

  async fn send_heartbeats_to_seeds(
    cache: &mut SeedConnCache, backoff_map: &mut HashMap<SocketAddr, Instant>, core_idx: usize,
    seed_addr_li: &[SocketAddr], node_id: u64, inc: u64,
  ) {
    let now = Instant::now();
    let mut fut_li: Vec<HbFut<'_>> = Vec::new();
    for &addr in seed_addr_li {
      if backoff_map.get(&addr).is_some_and(|&until| now < until) { continue; }
      let cached = cache.conn_map.get(&addr).filter(|c| !c.is_peer_draining() && !c.is_closed()).cloned();
      let ep_opt = if cached.is_some() { None } else { cached_ep_for(core_idx, addr, &mut cache.v4_ep, &mut cache.v6_ep).ok() };
      fut_li.push(Box::pin(async move {
        let rpc = match (cached, ep_opt) {
          (Some(r), _) => r,
          (None, Some(ep)) => match timeout(HEARTBEAT_RPC_TIMEOUT, ep.connect(addr)).await {
            Ok(Ok(conn)) => Rc::new(RpcClient::new(conn)),
            _ => return (addr, None, false),
          },
          (None, None) => return (addr, None, false),
        };
        let ok = matches!(
          timeout(HEARTBEAT_RPC_TIMEOUT, rpc.unary_with_opts::<WireHeartbeatReq, WireHeartbeatResp>(
            SVC_TOPO, M_TOPO_HEARTBEAT, &(node_id, inc), CallOpts::default().with_timeout(HEARTBEAT_RPC_TIMEOUT),
          )).await,
          Ok(Ok(_))
        );
        (addr, ok.then_some(rpc), ok)
      }));
    }
    if fut_li.is_empty() { return; }
    for (addr, rpc_opt, ok) in join_hb_futs(fut_li).await {
      if ok {
        backoff_map.remove(&addr);
        if let Some(rpc) = rpc_opt { cache.conn_map.insert(addr, rpc); }
      } else {
        cache.invalidate(addr);
        backoff_map.insert(addr, Instant::now() + HEARTBEAT_FAIL_COOLDOWN);
      }
    }
  }

  pub struct SeedConnCache {
    v4_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
    v6_ep: Option<Rc<PlainEndpoint<PlatDriver>>>,
    conn_map: HashMap<SocketAddr, Rc<RpcClient<PlatDriver>>>,
    fail_until: HashMap<SocketAddr, Instant>,
    active_idx: usize,
  }

  impl SeedConnCache {
    pub fn new() -> Self {
      Self { v4_ep: None, v6_ep: None, conn_map: HashMap::new(), fail_until: HashMap::new(), active_idx: 0 }
    }

    async fn get_or_connect(&mut self, core_idx: usize, addr: SocketAddr) -> CoreResult<Rc<RpcClient<PlatDriver>>, String> {
      self.get_or_connect_with_timeout(core_idx, addr, CONNECT_TIMEOUT).await
    }

    async fn get_or_connect_with_timeout(
      &mut self, core_idx: usize, addr: SocketAddr, conn_timeout: Duration,
    ) -> CoreResult<Rc<RpcClient<PlatDriver>>, String> {
      if let Some(existing) = self.conn_map.get(&addr) {
        if !existing.is_peer_draining() && !existing.is_closed() { return Ok(Rc::clone(existing)); }
        self.conn_map.remove(&addr);
      }
      let ep = cached_ep_for(core_idx, addr, &mut self.v4_ep, &mut self.v6_ep).map_err(|e| e.to_string())?;
      let conn = timeout(conn_timeout, ep.connect(addr)).await
        .map_err(|_| format!("connect `{addr}` timed out"))?
        .map_err(|e| format!("connect `{addr}` failed: {e}"))?;
      let rpc = Rc::new(RpcClient::new(conn));
      self.conn_map.insert(addr, Rc::clone(&rpc));
      Ok(rpc)
    }

    fn invalidate(&mut self, addr: SocketAddr) { self.conn_map.remove(&addr); self.fail_until.insert(addr, Instant::now() + Duration::from_millis(1_500)); }
    pub fn clear(&mut self) { self.conn_map.clear(); self.fail_until.clear(); self.v4_ep = None; self.v6_ep = None; self.active_idx = 0; }
  }

  /// Fetches `(shard_count, TopoSnapshot)` from any responsive peer in `seed_addr_li`.
  pub async fn fetch_snapshot_from_seeds(seed_addr_li: &[SocketAddr], core_idx: usize) -> Result<(u32, TopoSnapshot)> {
    if seed_addr_li.is_empty() { return Err(Error::Invalid(String::from("kv_peer_li discovery seeds cannot be empty"))); }
    let mut cache = SeedConnCache::new();
    let mut last_err = String::from("no kv peer seeds tried");
    for &addr in seed_addr_li {
      let Ok(rpc) = cache.get_or_connect(core_idx, addr).await.map_err(|e| last_err = e) else { continue };
      let dur = Duration::from_secs(3);
      match timeout(dur, rpc.unary_with_opts::<WireSnapReq, WireSyncResp>(SVC_TOPO, M_TOPO_SNAPSHOT, &(0, 0), CallOpts::default().with_timeout(dur))).await {
        Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
          Ok(TopoSyncPayload::Snapshot { shard_count, snap, .. }) if shard_count > 0 => return Ok((shard_count, snap)),
          Ok(_) => last_err = format!("peer `{addr}` has no authoritative shard topology yet"),
          Err(err) => last_err = err,
        },
        Ok(Err(err)) => { cache.invalidate(addr); last_err = format!("topo snapshot RPC to `{addr}` failed: {err}"); }
        Err(_) => { cache.invalidate(addr); last_err = format!("topo snapshot RPC to `{addr}` timed out"); }
      }
    }
    Err(Error::Server(format!("kv topology discovery failed across seeds: {last_err}")))
  }

  #[cfg(feature = "role-kv")]
  struct SeedRetry { dl_at: Instant, dl: Deadline, backoff: Duration, last_err: Option<Error> }

  #[cfg(feature = "role-kv")]
  impl SeedRetry {
    fn new(budget: Duration) -> Self {
      let dl_at = Instant::now() + budget;
      Self { dl_at, dl: Deadline::Instant(dl_at), backoff: Duration::from_millis(200), last_err: None }
    }
    async fn step<T>(&mut self, label: &str, stop: &Shutdown, fut: impl Future<Output = Result<T>>) -> Result<Option<T>> {
      if stop.hit() { return Err(self.last_err.take().unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown")))); }
      match select(stop.wait(), timeout_at(self.dl, fut)).await {
        Either::Left(()) => Err(self.last_err.take().unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown")))),
        Either::Right(Err(_)) => Err(self.last_err.take().unwrap_or_else(|| Error::Server(format!("{label} timed out after 20s")))),
        Either::Right(Ok(Ok(val))) => Ok(Some(val)),
        Either::Right(Ok(Err(err))) if matches!(err, Error::Invalid(_)) => Err(err),
        Either::Right(Ok(Err(err))) => {
          self.last_err = Some(err);
          let rem = self.dl_at.saturating_duration_since(Instant::now());
          if rem.is_zero() { return Err(self.last_err.take().unwrap_or_else(|| Error::Server(format!("{label} timed out")))); }
          if matches!(select(stop.wait(), sleep(self.backoff.min(rem))).await, Either::Left(())) { return Err(self.last_err.take().unwrap_or_else(|| Error::Server(format!("{label} interrupted by shutdown")))); }
          self.backoff = self.backoff.saturating_mul(2).min(Duration::from_secs(1));
          Ok(None)
        }
      }
    }
  }

  #[cfg(feature = "role-kv")]
  pub async fn allocate_incarnation_from_seeds(
    seed_addr_li: &[SocketAddr], core_idx: usize, update: &MemberUpdate, stop: &Shutdown,
  ) -> Result<(u64, u32, TopoSnapshot)> {
    if seed_addr_li.is_empty() { return Err(Error::Invalid(String::from("seed_addr_li cannot be empty for incarnation allocation"))); }
    let req: WireAllocIncReq = (update.id.0, update.locality.to_raw_parts(), encode_endpoint_set(&update.endpoint_li), update.roles.raw(), update.ready_roles.raw(), update.active, super::super::node::now_ms());
    let (mut cache, mut retry) = (SeedConnCache::new(), SeedRetry::new(Duration::from_secs(20)));
    loop {
      cache.fail_until.clear();
      let fut = async {
        let mut last_err = String::from("no topology seeds reached");
        for &seed in seed_addr_li {
          let Ok(rpc) = cache.get_or_connect(core_idx, seed).await.map_err(|e| last_err = e) else { continue };
          let dur = Duration::from_secs(5);
          match timeout(dur, rpc.unary_with_opts::<WireAllocIncReq, WireAllocIncResp>(SVC_TOPO, M_TOPO_ALLOC_INC, &req, CallOpts::default().with_timeout(dur))).await {
            Ok(Ok((true, inc, _ver, sc, snap_bytes, _))) => {
              let snap = TopoSnapshot::decode(&snap_bytes).map_err(|e| Error::Server(format!("invalid topo snapshot after alloc_inc: {e}")))?;
              return Ok((inc, sc, snap));
            }
            Ok(Ok((false, _, _, _, _, err))) => last_err = err,
            Ok(Err(err)) => { cache.invalidate(seed); last_err = err.to_string(); }
            Err(_) => { cache.invalidate(seed); last_err = format!("alloc_inc RPC to `{seed}` timed out"); }
          }
        }
        Err(Error::Server(format!("allocate incarnation failed across seeds: {last_err}")))
      };
      if let Some(res) = retry.step("incarnation allocation", stop, fut).await? { return Ok(res); }
    }
  }

  #[cfg(feature = "role-kv")]
  async fn send_topo_mutation_to_seeds<Req: icode::Encode>(
    cache: &mut SeedConnCache, seed_addr_li: &[SocketAddr], core_idx: usize, req: &Req,
    meta: (u32, &str, Duration, Duration),
  ) -> Result<(u32, TopoSnapshot)> {
    let (method_id, label, conn_timeout, rpc_timeout) = meta;
    if seed_addr_li.is_empty() { return Err(Error::Invalid(format!("seed_addr_li cannot be empty for {label}"))); }
    let (len, now, mut last_err, mut tried_any) = (seed_addr_li.len(), Instant::now(), String::from("no kv peer seeds reached"), false);
    let start = cache.active_idx % len;
    for off in 0..len {
      let idx = (start + off) % len;
      let addr = seed_addr_li[idx];
      if cache.fail_until.get(&addr).is_some_and(|&dl| now < dl) && (off + 1 < len || tried_any) { continue; }
      tried_any = true;
      let Ok(rpc) = cache.get_or_connect_with_timeout(core_idx, addr, conn_timeout).await.map_err(|e| last_err = e) else {
        cache.invalidate(addr); cache.active_idx = (idx + 1) % len; continue;
      };
      match timeout(rpc_timeout, rpc.unary_with_opts::<Req, WireSyncResp>(SVC_TOPO, method_id, req, CallOpts::default().with_timeout(rpc_timeout))).await {
        Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
          Ok(TopoSyncPayload::Snapshot { shard_count, snap, .. }) => { cache.fail_until.remove(&addr); cache.active_idx = idx; return Ok((shard_count, snap)); }
          Ok(_) => { cache.fail_until.remove(&addr); cache.active_idx = (idx + 1) % len; last_err = format!("unexpected non-snapshot response for {label}"); }
          Err(err) => { cache.fail_until.remove(&addr); cache.active_idx = (idx + 1) % len; last_err = err; }
        },
        Ok(Err(err)) => { cache.invalidate(addr); cache.active_idx = (idx + 1) % len; last_err = err.to_string(); }
        Err(_) => { cache.invalidate(addr); cache.active_idx = (idx + 1) % len; last_err = format!("topo {label} RPC to `{addr}` timed out"); }
      }
    }
    Err(Error::Server(format!("topo {label} failed: {last_err}")))
  }

  #[cfg(feature = "role-kv")]
  pub async fn announce_to_seeds(
    seed_addr_li: &[SocketAddr], core_idx: usize, req: &super::super::node_topo::TopoAnnounceReq, stop: &Shutdown,
  ) -> Result<(u32, TopoSnapshot)> {
    let raw_grant_li: Vec<(u64, u64, u64)> = req.shard_li.iter().map(|g| (g.shard_id, g.owner, g.epoch)).collect();
    let wire_req: WireAnnounceReq = (req.node_id, req.incarnation, req.locality.to_raw_parts(), encode_endpoint_set(&req.endpoint_li), req.role_bits, req.ready_role_bits, req.active, raw_grant_li);
    let (mut cache, mut retry) = (SeedConnCache::new(), SeedRetry::new(Duration::from_secs(20)));
    loop {
      cache.fail_until.clear();
      let fut = send_topo_mutation_to_seeds(&mut cache, seed_addr_li, core_idx, &wire_req, (M_TOPO_ANNOUNCE, "announce", CONNECT_TIMEOUT, Duration::from_secs(5)));
      if let Some(res) = retry.step("announce", stop, fut).await? { return Ok(res); }
    }
  }

  /// Submits an authoritative shard grant or clear through Witness consensus using a persistent [`SeedConnCache`] (`IF143`).
  #[cfg(feature = "role-kv")]
  pub async fn sync_shard_grant_to_seeds_cached(
    cache: &mut SeedConnCache, seed_addr_li: &[SocketAddr], core_idx: usize, grant: (u64, u64, u64), remove: bool,
  ) -> Result<(u32, TopoSnapshot)> {
    let req: WireShardOpReq = (grant.0, grant.1, grant.2, remove);
    let (ct, rt) = if seed_addr_li.len() > 1 { (Duration::from_millis(500), Duration::from_millis(1_200)) } else { (CONNECT_TIMEOUT, Duration::from_secs(5)) };
    send_topo_mutation_to_seeds(cache, seed_addr_li, core_idx, &req, (M_TOPO_SHARD_OP, "shard op", ct, rt)).await
  }

  pub fn bind_client_ep_for(core_idx: usize, target: SocketAddr) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
    PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(target), plain_cfg(core_idx))
      .map(Rc::new).map_err(|err| Error::Server(format!("kv client bind failed: {err}")))
  }

  fn cached_ep_for(core_idx: usize, addr: SocketAddr, v4_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>, v6_ep: &mut Option<Rc<PlainEndpoint<PlatDriver>>>) -> Result<Rc<PlainEndpoint<PlatDriver>>> {
    let slot = if addr.is_ipv6() { v6_ep } else { v4_ep };
    if let Some(ep) = slot { return Ok(Rc::clone(ep)); }
    let ep = bind_client_ep_for(core_idx, addr)?;
    *slot = Some(Rc::clone(&ep));
    Ok(ep)
  }

  #[inline]
  fn member_data_addr(m: &MemberInfo) -> Option<SocketAddr> {
    m.endpoint_li.primary_for_plane(PlaneMask::DATA).map(|ep| ep.addr).or_else(|| m.endpoint_li.primary_addr())
  }

  pub fn target_for_kv_client(snap: &TopoSnapshot, seed_addr_li: &[SocketAddr], peer_listen: Option<SocketAddr>) -> SocketAddr {
    if let Some(addr) = snap.member_li.iter().filter(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)).find_map(member_data_addr) { return addr; }
    if let Some(addr) = snap.member_li.iter().find_map(member_data_addr) { return addr; }
    seed_addr_li.first().copied().or(peer_listen).unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0))
  }

  #[derive(Default)]
  pub struct TrackedPeers {
    desired_map: HashMap<NodeId, (u64, SocketAddr)>,
    connected_map: HashMap<NodeId, (u64, SocketAddr)>,
    connect_fail_until: HashMap<NodeId, Instant>,
  }

  fn peer_pool_needs_sync<S: KvLocalStore + 'static>(client: &KvRpcClient<PlatDriver, S>, self_node: NodeId, tracked: &Rc<RefCell<TrackedPeers>>) -> bool {
    if client.peer_ids().into_iter().any(|id| !client.has_live_peer(id)) { return true; }
    let (now, tr) = (Instant::now(), tracked.borrow());
    client.routable_members().into_iter().any(|m| {
      m.id != self_node && m.state == MemberState::Active && member_data_addr(&m).is_some()
        && !client.has_live_peer(m.id) && tr.connect_fail_until.get(&m.id).is_none_or(|&until| now >= until)
    })
  }

  /// Reconciles `KvRpcClient` peer connections against adopted [`TopoSnapshot`] members (`IF89`).
  pub async fn sync_peer_pool<S: KvLocalStore + 'static>(
    client: &KvRpcClient<PlatDriver, S>, ep: &PlainEndpoint<PlatDriver>, self_node: NodeId, tracked: &Rc<RefCell<TrackedPeers>>, snap: &TopoSnapshot,
  ) {
    if snap.ver.0 < client.topo_ver() { return; }
    let active_li: Vec<MemberInfo> = snap.member_li.iter().filter(|m| m.id != self_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)).cloned().collect();
    {
      let mut tr = tracked.borrow_mut();
      let prev_desired = mem::take(&mut tr.desired_map);
      for m in &active_li {
        if let Some(sock) = member_data_addr(m) {
          let target = (m.incarnation, sock);
          if prev_desired.get(&m.id) != Some(&target) { tr.connect_fail_until.remove(&m.id); }
          tr.desired_map.insert(m.id, target);
        }
      }
      let mut evict_li: Vec<NodeId> = tr.connected_map.iter()
        .filter(|(id, cur)| tr.desired_map.get(*id) != Some(*cur) || !client.has_live_peer(**id))
        .map(|(id, _)| *id).collect();
      for id in client.peer_ids() {
        if (!tr.desired_map.contains_key(&id) || !client.has_live_peer(id)) && !evict_li.contains(&id) { evict_li.push(id); }
      }
      for id in evict_li { tr.connected_map.remove(&id); let _ = client.remove_peer(id); }
    }
    for m in active_li {
      let Some(sock) = member_data_addr(&m) else { continue };
      let target = (m.incarnation, sock);
      let already_ready = {
        let tr = tracked.borrow();
        tr.desired_map.get(&m.id) == Some(&target) && tr.connected_map.get(&m.id) == Some(&target) && client.has_live_peer(m.id)
      };
      if already_ready { continue; }
      let Ok(Ok(conn)) = timeout(CONNECT_TIMEOUT, ep.connect(sock)).await else {
        tracked.borrow_mut().connect_fail_until.insert(m.id, Instant::now() + PEER_CONNECT_COOLDOWN);
        continue;
      };
      let still_desired = tracked.borrow().desired_map.get(&m.id) == Some(&target);
      let still_adopted = client.routable_members().iter().any(|cur| cur.id == m.id && cur.incarnation == m.incarnation && member_data_addr(cur) == Some(sock));
      if still_desired && still_adopted {
        let _ = client.add_peer(m.id, RpcClient::new(conn));
        let mut tr = tracked.borrow_mut();
        tr.connected_map.insert(m.id, target);
        tr.connect_fail_until.remove(&m.id);
      } else { drop(conn); }
    }
  }

  /// Builds a pure-remote `ClusterRouter` + `KvRpcClient` verified against `seed_addr_li` (`IF89`).
  pub async fn build_remote_kv_client(
    node_id: u32,
    seed_addr_li: &[SocketAddr],
    core_idx: usize,
  ) -> Result<(Rc<KvRpcClient<PlatDriver, NodeLocalKv>>, Rc<PlainEndpoint<PlatDriver>>, Rc<RefCell<TrackedPeers>>)> {
    let spi_node = cluster_spi_node_id(node_id)?;
    let (shard_count, snap) = fetch_snapshot_from_seeds(seed_addr_li, core_idx).await?;
    if !snap.member_li.iter().any(|m| m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)) {
      return Err(Error::Invalid(String::from("kv topology snapshot has zero active DATA storage nodes")));
    }
    let mut router = ClusterRouter::new(spi_node, shard_count, TopoView::default())
      .map_err(|err| Error::Server(format!("ClusterRouter init failed: {err}")))?;
    let _ = router
      .install_snapshot(&snap)
      .map_err(|err| Error::Server(format!("ClusterRouter install_snapshot failed: {err}")))?;
    let client = Rc::new(
      KvRpcClient::new(router, NodeLocalKv::default(), Duration::from_secs(5), 4).with_topo_refresh_queue(),
    );
    let target = target_for_kv_client(&snap, seed_addr_li, None);
    let ep = bind_client_ep_for(core_idx, target)?;
    let tracked = Rc::new(RefCell::new(TrackedPeers::default()));
    sync_peer_pool(&client, &ep, spi_node, &tracked, &snap).await;
    let has_connected = snap
      .member_li
      .iter()
      .filter(|m| m.id != spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA))
      .any(|m| client.has_peer(m.id));
    if !has_connected {
      return Err(Error::Server(String::from("failed to connect to any active DATA storage peer")));
    }
    Ok((client, ep, tracked))
  }

  enum SeedPollOutcome {
    Payload(Box<TopoSyncPayload>),
    Failed,
  }

  async fn poll_any_seed_cached(
    cache: &mut SeedConnCache,
    core_idx: usize,
    seed_addr_li: &[SocketAddr],
    min_ver: u64,
    wait_ms: u64,
    seed_cursor: &mut usize,
  ) -> SeedPollOutcome {
    if seed_addr_li.is_empty() {
      return SeedPollOutcome::Failed;
    }
    let start_idx = *seed_cursor;
    let len = seed_addr_li.len();
    let mut had_transport_err = false;
    let mut lag_unchanged: Option<TopoSyncPayload> = None;
    for off in 0..len {
      let idx = (start_idx + off) % len;
      let addr = seed_addr_li[idx];
      let cur_wait = if off == 0 { wait_ms } else { 0 };
      let method = if min_ver == 0 && cur_wait == 0 { M_TOPO_SNAPSHOT } else { M_TOPO_WAIT_UPDATE };
      let req: WireSnapReq = (min_ver, cur_wait);
      let wait_dur = Duration::from_millis(cur_wait.saturating_add(2_000));
      let Ok(rpc) = cache.get_or_connect(core_idx, addr).await else {
        had_transport_err = true;
        continue;
      };
      match timeout(wait_dur, rpc.unary_with_opts::<WireSnapReq, WireSyncResp>(SVC_TOPO, method, &req, CallOpts::default().with_timeout(wait_dur))).await {
        Ok(Ok(wire)) => match wire_to_sync_payload(wire) {
          Ok(TopoSyncPayload::Unchanged { ver, shard_count }) if min_ver > 0 && ver < min_ver => {
            lag_unchanged.get_or_insert(TopoSyncPayload::Unchanged { ver, shard_count });
          }
          Ok(payload) => {
            *seed_cursor = idx;
            return SeedPollOutcome::Payload(Box::new(payload));
          }
          Err(_) => had_transport_err = true,
        },
        Ok(Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Timeout)) | Err(_) => {
          had_transport_err = true;
          cache.invalidate(addr);
        }
        Ok(Err(_)) => had_transport_err = true,
      }
    }
    if let Some(p) = lag_unchanged && (wait_ms == 0 || !had_transport_err) {
      return SeedPollOutcome::Payload(Box::new(p));
    }
    SeedPollOutcome::Failed
  }

  struct SyncApplyCtx<'a, S: KvLocalStore + 'static> {
    client: &'a KvRpcClient<PlatDriver, S>,
    ep: &'a PlainEndpoint<PlatDriver>,
    self_node: NodeId,
    tracked: &'a Rc<RefCell<TrackedPeers>>,
    local_topo: Option<&'a NodeTopoCoord>,
    seed_cache: &'a mut SeedConnCache,
    core_idx: usize,
    seed_addr_li: &'a [SocketAddr],
  }

  async fn apply_sync_payload<S: KvLocalStore + 'static>(
    ctx: &mut SyncApplyCtx<'_, S>,
    payload: TopoSyncPayload,
    from_local: bool,
  ) -> Option<TopoSnapshot> {
    match payload {
      TopoSyncPayload::Unchanged { .. } => None,
      TopoSyncPayload::Deltas { delta_li, .. } => {
        let mut adopted = false;
        let mut need_snapshot = false;
        for delta in delta_li {
          match ctx.client.apply_ordered(delta) {
            Ok(ApplyOutcome::Applied(applied_li)) if !applied_li.is_empty() => adopted = true,
            Ok(ApplyOutcome::BufferedGap { .. }) | Err(_) => {
              need_snapshot = true;
              break;
            }
            Ok(ApplyOutcome::Applied(_) | ApplyOutcome::IgnoredStale) => {}
          }
        }
        if need_snapshot {
          if from_local && let Some(lt) = ctx.local_topo && let Ok((_, _, snap)) = lt.build_snapshot().await
            && matches!(ctx.client.install_snapshot(&snap), Ok(true))
          { sync_peer_pool(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap).await; return Some(snap); }
          let mut snap_cursor = 0_usize;
          if let SeedPollOutcome::Payload(box_p) =
            poll_any_seed_cached(ctx.seed_cache, ctx.core_idx, ctx.seed_addr_li, 0, 0, &mut snap_cursor).await
            && let TopoSyncPayload::Snapshot { shard_count, snap, .. } = *box_p
          {
            if let Some(lt) = ctx.local_topo { lt.merge_snapshot(shard_count, snap.clone()).await; }
            if matches!(ctx.client.install_snapshot(&snap), Ok(true)) {
              sync_peer_pool(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap).await;
              return Some(snap);
            }
          }
          if !from_local && let Some(lt) = ctx.local_topo && let Ok((_, _, snap)) = lt.build_snapshot().await
            && matches!(ctx.client.install_snapshot(&snap), Ok(true))
          { sync_peer_pool(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap).await; return Some(snap); }
        }
        if adopted {
          let snap = ctx.client.topo_snapshot();
          if !from_local && let Some(lt) = ctx.local_topo {
            lt.merge_snapshot(0, snap.clone()).await;
          }
          sync_peer_pool(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap).await;
          return Some(snap);
        }
        None
      }
      TopoSyncPayload::Snapshot { shard_count, snap, .. } => {
        if !from_local && let Some(lt) = ctx.local_topo {
          lt.merge_snapshot(shard_count, snap.clone()).await;
        }
        if matches!(ctx.client.install_snapshot(&snap), Ok(true)) {
          sync_peer_pool(ctx.client, ctx.ep, ctx.self_node, ctx.tracked, &snap).await;
          return Some(snap);
        }
        None
      }
    }
  }

  /// Arguments bundling peer-sync state for [`spawn_topo_sync_loops`].
  pub struct TopoSyncArgs<S: KvLocalStore + 'static> {
    pub client: Rc<KvRpcClient<PlatDriver, S>>, pub ep: Rc<PlainEndpoint<PlatDriver>>, pub self_node: NodeId,
    pub seed_addrs: Vec<SocketAddr>, pub tracked: Rc<RefCell<TrackedPeers>>, pub local_topo: Option<NodeTopoCoord>,
  }

  /// Spawns single-core serial topology refresh + long-poll subscriber reconciliation (`IF89` + `IF186`).
  pub fn spawn_topo_sync_loops<S: KvLocalStore + 'static>(args: TopoSyncArgs<S>, stop: &Shutdown) -> Result<Vec<ListenerHandle>> {
    let TopoSyncArgs { client, ep, self_node, seed_addrs: seed_addr_li, tracked, local_topo } = args;
    if seed_addr_li.is_empty() && local_topo.is_none() { return Ok(Vec::new()); }
    let (has_local, hb_client, hb_seeds, loop_stop) = (local_topo.is_some(), Rc::clone(&client), seed_addr_li.clone(), stop.clone());
    let handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let (mut seed_cache, mut remote_backoff_ms, mut remote_next_poll_at, mut seed_cursor, core_idx) =
        (SeedConnCache::new(), 0_u64, None::<Instant>, 0_usize, 0_usize);
      let (mut local_min_ver, mut remote_min_ver) = (client.topo_ver(), client.topo_ver());
      enum StepAction { Stop, Refresh(u64), Payload { from_remote: bool, payload: Box<TopoSyncPayload> }, RemoteFailed }
      loop {
        if loop_stop.hit() { break; }
        let cur_ver = client.topo_ver();
        local_min_ver = local_min_ver.max(cur_ver);
        remote_min_ver = remote_min_ver.max(cur_ver);
        let step = {
          let refresh_fut = client.next_topo_refresh();
          let local_fut = async { match local_topo.as_ref() { Some(lt) => lt.wait_for_sync(local_min_ver, Duration::from_millis(LONG_POLL_WAIT_MS)).await, None => pending().await } };
          let mut next_cursor = seed_cursor;
          let remote_fut = async {
            if seed_addr_li.is_empty() { return pending().await; }
            if let Some(dl) = remote_next_poll_at { let rem = dl.saturating_duration_since(Instant::now()); if !rem.is_zero() { sleep(rem).await; } }
            poll_any_seed_cached(&mut seed_cache, core_idx, &seed_addr_li, remote_min_ver, LONG_POLL_WAIT_MS, &mut next_cursor).await
          };
          match select(loop_stop.wait(), select(refresh_fut, select(local_fut, remote_fut))).await {
            Either::Left(()) | Either::Right(Either::Left(None)) | Either::Right(Either::Right(Either::Left(Err(_)))) => StepAction::Stop,
            Either::Right(Either::Left(Some((req_id, _)))) => StepAction::Refresh(req_id),
            Either::Right(Either::Right(Either::Left(Ok(p)))) => StepAction::Payload { from_remote: false, payload: Box::new(p) },
            Either::Right(Either::Right(Either::Right(SeedPollOutcome::Payload(p)))) => { seed_cursor = next_cursor; StepAction::Payload { from_remote: true, payload: p } }
            Either::Right(Either::Right(Either::Right(SeedPollOutcome::Failed))) => { seed_cursor = next_cursor; StepAction::RemoteFailed }
          }
        };
        match step {
          StepAction::Stop => break,
          StepAction::Refresh(req_id) => {
            let mut snap_opt = None;
            if let Some(ref lt) = local_topo && let Ok((_, _, snap)) = lt.build_snapshot().await && matches!(client.install_snapshot(&snap), Ok(true)) {
              sync_peer_pool(&client, &ep, self_node, &tracked, &snap).await;
              snap_opt = Some(snap);
            }
            if !seed_addr_li.is_empty()
              && let SeedPollOutcome::Payload(payload) = poll_any_seed_cached(&mut seed_cache, core_idx, &seed_addr_li, client.topo_ver(), 0, &mut seed_cursor).await
            {
              remote_backoff_ms = 0; remote_next_poll_at = None;
              let mut ctx = SyncApplyCtx { client: &client, ep: &ep, self_node, tracked: &tracked, local_topo: local_topo.as_ref(), seed_cache: &mut seed_cache, core_idx, seed_addr_li: &seed_addr_li };
              if let Some(adopted) = apply_sync_payload(&mut ctx, *payload, false).await { snap_opt = Some(adopted); }
              else if snap_opt.is_none() { snap_opt = Some(client.topo_snapshot()); }
            }
            if peer_pool_needs_sync(&client, self_node, &tracked) {
              let snap = client.topo_snapshot();
              sync_peer_pool(&client, &ep, self_node, &tracked, &snap).await;
            }
            client.finish_topo_refresh_snapshot(req_id, snap_opt);
          }
          StepAction::Payload { from_remote, payload } => {
            if from_remote { remote_backoff_ms = 0; remote_next_poll_at = None; }
            let v_opt = match &*payload { TopoSyncPayload::Deltas { ver, .. } | TopoSyncPayload::Snapshot { ver, .. } => Some(*ver), TopoSyncPayload::Unchanged { .. } => None };
            if let Some(ver) = v_opt {
              if from_remote { remote_min_ver = remote_min_ver.max(ver); } else { local_min_ver = local_min_ver.max(ver); }
              let mut ctx = SyncApplyCtx { client: &client, ep: &ep, self_node, tracked: &tracked, local_topo: local_topo.as_ref(), seed_cache: &mut seed_cache, core_idx, seed_addr_li: &seed_addr_li };
              let _ = apply_sync_payload(&mut ctx, *payload, !from_remote).await;
            }
          }
          StepAction::RemoteFailed => {
            seed_cursor = seed_cursor.wrapping_add(1);
            remote_backoff_ms = if remote_backoff_ms == 0 { BASE_RETRY_BACKOFF_MS } else { remote_backoff_ms.saturating_mul(2).min(MAX_RETRY_BACKOFF_MS) };
            remote_next_poll_at = Some(Instant::now() + Duration::from_millis(remote_backoff_ms));
          }
        }
        if peer_pool_needs_sync(&client, self_node, &tracked) {
          let snap = client.topo_snapshot();
          sync_peer_pool(&client, &ep, self_node, &tracked, &snap).await;
        }
      }
      client.close_topo_refresh(); seed_cache.clear(); Ok(())
    }).map_err(|err| Error::Server(format!("failed to spawn topo sync loop: {err}")))?;
    let mut handles = vec![handle];
    if has_local && !hb_seeds.is_empty() {
      let hb_stop = stop.clone();
      let hb_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let (mut hb_cache, mut backoff_map) = (SeedConnCache::new(), HashMap::new());
        loop {
          if hb_stop.hit() { break; }
          let inc_opt = hb_client.topo_snapshot().member_li.into_iter()
            .find(|m| m.id == self_node && m.state != MemberState::Down).map(|m| m.incarnation);
          if let Some(inc) = inc_opt {
            let fut = send_heartbeats_to_seeds(&mut hb_cache, &mut backoff_map, 0, &hb_seeds, self_node.0, inc);
            if matches!(select(hb_stop.wait(), fut).await, Either::Left(())) { break; }
          }
          if matches!(select(hb_stop.wait(), sleep(HEARTBEAT_INTERVAL)).await, Either::Left(())) { break; }
        }
        hb_cache.clear();
        Ok(())
      }).map_err(|err| Error::Server(format!("failed to spawn topo heartbeat loop: {err}")))?;
      handles.push(hb_handle);
    }
    Ok(handles)
  }

  /// Composite RPC handler serving `SVC_KV` and `SVC_TOPO` on `peer_listen + 0` (`IF89`).
  #[derive(Clone)]
  pub struct NodePeerRpcHandler<S> {
    kv: KvRpcHandler<S>,
    topo: NodeTopoCoord,
    shard_ctrl: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  }

  impl<S: KvLocalStore + Clone + 'static> NodePeerRpcHandler<S> {
    /// Creates a multiplexed handler wrapping `kv` and `topo`.
    #[must_use]
    pub fn new(kv: KvRpcHandler<S>, topo: NodeTopoCoord, shard_ctrl: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>) -> Self {
      Self { kv, topo, shard_ctrl }
    }
  }

  impl<S: KvLocalStore + Clone + 'static> RpcHandler<PlatDriver> for NodePeerRpcHandler<S> {
    async fn handle(&self, ctx: CallCtx, first: RpcFrame, mut stream: PlainStream<PlatDriver>) -> RpcResult<()> {
      if first.service_id != SVC_TOPO { return self.kv.handle(ctx, first, stream).await; }
      match first.method_id {
        M_TOPO_SNAPSHOT => {
          let req: WireSnapReq = decode_msg(&first.payload).unwrap_or((0, 0));
          let res = self.topo.build_snapshot().await.map(|(ver, sc, snap)| {
            if req.0 > 0 && ver <= req.0 { TopoSyncPayload::Unchanged { ver, shard_count: sc } }
            else { TopoSyncPayload::Snapshot { ver, shard_count: sc, snap } }
          });
          write_topo_frame(&mut stream, M_TOPO_SNAPSHOT, encode_msg(&sync_payload_to_wire(res))?).await
        }
        M_TOPO_WAIT_UPDATE => {
          let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, ERR_TOPO_BAD_REQ, "bad wait req").await; };
          let res = self.topo.wait_for_sync(req.0, Duration::from_millis(req.1.clamp(10, 10_000))).await;
          if let Err(ref e) = res && e.to_string().contains("too many topology waiters") { return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, ERR_TOPO_UNAVAILABLE, &e.to_string()).await; }
          write_topo_frame(&mut stream, M_TOPO_WAIT_UPDATE, encode_msg(&sync_payload_to_wire(res))?).await
        }
        M_TOPO_ANNOUNCE => {
          let Ok((nid, inc, loc, ep_bytes, rb, rrb, active, raw_grant_li)) = decode_msg::<WireAnnounceReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, ERR_TOPO_BAD_REQ, "bad announce req").await; };
          let Ok((locality, endpoint_li)) = decode_wire_net(loc, &ep_bytes) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, ERR_TOPO_BAD_REQ, "invalid announce locality/endpoints").await; };
          let grant_li = raw_grant_li.into_iter().map(|(shard_id, owner, epoch)| WireShardGrant { shard_id, owner, epoch }).collect();
          let update = MemberUpdate { id: NodeId::new(nid), incarnation: inc, locality, endpoint_li, roles: NodeRoleMask::from_raw(rb), ready_roles: NodeRoleMask::from_raw(rrb), active };
          let res = self.topo.authoritative_announce(update, grant_li, 0).await.map(|(sc, snap)| TopoSyncPayload::Snapshot { ver: snap.ver.0, shard_count: sc, snap });
          write_topo_frame(&mut stream, M_TOPO_ANNOUNCE, encode_msg(&sync_payload_to_wire(res))?).await
        }
        M_TOPO_HEARTBEAT => {
          let Ok((_, _)) = decode_msg::<WireHeartbeatReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_HEARTBEAT, ERR_TOPO_BAD_REQ, "bad heartbeat req").await; };
          write_topo_frame(&mut stream, M_TOPO_HEARTBEAT, encode_msg(&(true, String::new()))?).await
        }
        M_TOPO_ALLOC_INC => {
          let Ok((nid, loc, ep_bytes, r, rr, active, _)) = decode_msg::<WireAllocIncReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, ERR_TOPO_BAD_REQ, "bad alloc_inc req").await; };
          let Ok((locality, endpoint_li)) = decode_wire_net(loc, &ep_bytes) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, ERR_TOPO_BAD_REQ, "invalid alloc_inc locality/endpoints").await; };
          let resp: WireAllocIncResp = match self.topo.allocate_incarnation(NodeId::new(nid), (locality, endpoint_li), NodeRoleMask::from_raw(r), NodeRoleMask::from_raw(rr), active).await {
            Ok(inc) => match self.topo.build_snapshot().await { Ok((ver, sc, snap)) => (true, inc, ver, sc, snap.encode(), String::new()), Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()) },
            Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()),
          };
          write_topo_frame(&mut stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
        }
        M_TOPO_UPDATE_ENDPOINTS => {
          let Ok((nid, inc, ep_bytes, expected_ver, _)) = decode_msg::<WireUpdateEndpointsReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_UPDATE_ENDPOINTS, ERR_TOPO_BAD_REQ, "bad update_endpoints req").await; };
          let Ok(ep_li) = anydb_cluster_topo::decode_endpoint_set(&ep_bytes) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_UPDATE_ENDPOINTS, ERR_TOPO_BAD_REQ, "invalid endpoint set").await; };
          let sync = match self.topo.update_member_endpoints(NodeId::new(nid), inc, ep_li, TopoVer(expected_ver)).await {
            Ok(_) => self.topo.build_snapshot().await.map(|(ver, sc, snap)| TopoSyncPayload::Snapshot { ver, shard_count: sc, snap }),
            Err(e) => Err(e),
          };
          write_topo_frame(&mut stream, M_TOPO_UPDATE_ENDPOINTS, encode_msg(&sync_payload_to_wire(sync))?).await
        }
        M_TOPO_LIFECYCLE => {
          let Ok((op_kind, arg0, arg1, arg2, _, sc)) = decode_msg::<WireLifecycleReq>(&first.payload) else {
            return send_err(&mut stream, SVC_TOPO, M_TOPO_LIFECYCLE, ERR_TOPO_BAD_REQ, "bad lifecycle req").await;
          };
          let res: Result<()> = match op_kind {
            LIFECYCLE_BEGIN_DRAIN => self.topo.begin_drain_member(NodeId::new(arg0), arg1).await,
            LIFECYCLE_MARK_DOWN => self.topo.mark_down_member(NodeId::new(arg0), arg1).await,
            LIFECYCLE_UPSERT_GRANT => { self.topo.upsert_shard_grant(ShardId::new(arg0), NodeId::new(arg1), Epoch::new(arg2)).await; Ok(()) }
            LIFECYCLE_REMOVE_GRANT => { self.topo.remove_shard_grant(ShardId::new(arg0), NodeId::new(arg1)).await; Ok(()) }
            LIFECYCLE_SET_SHARD_COUNT => { self.topo.set_shard_count(sc).await; Ok(()) }
            _ => return send_err(&mut stream, SVC_TOPO, M_TOPO_LIFECYCLE, ERR_TOPO_BAD_REQ, "unknown lifecycle op").await,
          };
          let sync = match res {
            Ok(()) => self.topo.build_snapshot().await.map(|(ver, sc, snap)| TopoSyncPayload::Snapshot { ver, shard_count: sc, snap }),
            Err(e) => Err(e),
          };
          write_topo_frame(&mut stream, M_TOPO_LIFECYCLE, encode_msg(&sync_payload_to_wire(sync))?).await
        }
        M_TOPO_SHARD_OP => {
          let Ok((shard, owner, epoch, remove)) = decode_msg::<WireShardOpReq>(&first.payload) else {
            return send_err(&mut stream, SVC_TOPO, M_TOPO_SHARD_OP, ERR_TOPO_BAD_REQ, "bad shard op req").await;
          };
          if remove { self.topo.remove_shard_grant(ShardId::new(shard), NodeId::new(owner)).await; }
          else { self.topo.upsert_shard_grant(ShardId::new(shard), NodeId::new(owner), Epoch::new(epoch)).await; }
          let sync = self.topo.build_snapshot().await.map(|(ver, sc, snap)| TopoSyncPayload::Snapshot { ver, shard_count: sc, snap });
          write_topo_frame(&mut stream, M_TOPO_SHARD_OP, encode_msg(&sync_payload_to_wire(sync))?).await
        }
        M_SHARD_DRAIN | M_SHARD_ACQUIRE => handle_shard_ctrl(self.shard_ctrl.as_ref(), first.method_id, &first.payload, &mut stream).await,
        _ => send_err(&mut stream, SVC_TOPO, first.method_id, 404, "unknown topo method").await,
      }
    }
  }

  async fn handle_shard_ctrl(ctrl: Option<&MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>, method_id: u32, payload: &[u8], stream: &mut PlainStream<PlatDriver>) -> RpcResult<()> {
    let raw: Vec<u8> = match decode_msg(payload) { Ok(r) => r, Err(e) => return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_BAD_REQ, &e.to_string()).await };
    let Some(tx) = ctrl else { return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_UNAVAILABLE, "node does not host local KV shards").await; };
    let (reply_tx, reply_rx) = mpmc::one_async();
    let cmd = if method_id == M_SHARD_DRAIN {
      let req: ShardDrainReq = match sonic_rs::from_slice(&raw) { Ok(r) => r, Err(e) => return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_BAD_REQ, &e.to_string()).await };
      NodeShardCtrlCmd::Drain { shard_id: req.shard_id, expected_owner: req.expected_owner, expected_epoch: req.expected_epoch, reply: reply_tx }
    } else {
      let req: ShardCtrlReq = match sonic_rs::from_slice(&raw) { Ok(r) => r, Err(e) => return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_BAD_REQ, &e.to_string()).await };
      NodeShardCtrlCmd::Acquire { shard_id: req.shard_id, reply: reply_tx }
    };
    if tx.send(cmd).await.is_err() { return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_UNAVAILABLE, "shard control loop closed").await; }
    let resp = match reply_rx.recv().await {
      Ok(Ok(epoch)) => ShardCtrlResp { ok: true, epoch, err: String::new() },
      Ok(Err(err)) => ShardCtrlResp { ok: false, epoch: 0, err: err.to_string() },
      Err(_) => ShardCtrlResp { ok: false, epoch: 0, err: String::from("shard control reply dropped") },
    };
    let json = sonic_rs::to_vec(&resp).map_err(|e| RpcErr::Codec(e.to_string().into()))?;
    write_topo_frame(stream, method_id, encode_msg(&json)?).await
  }
}

#[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
pub use sync_impl::{NodePeerRpcHandler, TopoSyncArgs, TrackedPeers, bind_client_ep_for, build_remote_kv_client, fetch_snapshot_from_seeds, spawn_topo_sync_loops, sync_peer_pool, target_for_kv_client};
#[cfg(feature = "role-kv")]
pub use sync_impl::{allocate_incarnation_from_seeds, announce_to_seeds};
#[cfg(feature = "role-kv")]
pub(super) use sync_impl::{SeedConnCache, sync_shard_grant_to_seeds_cached};
