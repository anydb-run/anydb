//! Shard orphan takeover watcher, shard control router, and peer KV RPC server.

use core::{cell::RefCell, pin::pin, time::Duration};
use std::{
  collections::{BTreeSet, VecDeque},
  net::SocketAddr,
  rc::Rc,
  result::Result as StdResult,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{TopoSnapshot, TopoView};
use anydb_kv_rpc::KvRpcHandler;
use anydb_net::Shutdown;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
#[cfg(not(feature = "quic-mtls"))]
use anydb_runtime_meta::infer_net_class;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
#[cfg(not(feature = "quic-mtls"))]
use anydb_spi_type::NetClass as SpiNetClass;
use anydb_spi_type::{DeadlineMs, NodeEndpointSet, NodeId, ShardId, offset_peer_addr};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};
use hio_ctrl::ExpBackoff;
use hio_exec::{
  Deadline, Either, cold_pin, select, sleep, timeout_at, try_now_ns, try_spawn_local_in,
};
use hio_net::NetCore as DriverNetCore;
#[cfg(not(feature = "quic-mtls"))]
use hio_quic_plain::PlainEndpointSet;
#[cfg(not(feature = "quic-mtls"))]
use hio_rpc::RpcSetServer;
#[cfg(feature = "quic-mtls")]
use hio_rpc::ServerLimits;
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

#[cfg(not(feature = "quic-mtls"))]
use super::super::node::plain_cfg;
#[cfg(feature = "quic-mtls")]
use super::super::peer_mtls::{DEFAULT_PEER_ALPN, PeerTransportCfg};
use super::{
  super::{
    bootstrap::{ListenerHandle, drain_rpc_server},
    node_kv::{AcquireErr, CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh},
    node_topo::{NodePeerRpcHandler, NodeShardCtrlCmd},
    sched::BACKGROUND_GROUP,
  },
  dispatch::{COLD_REPLY_POOL_CAP, KvReply, NodeCoreKvDispatch, pooled_raw_reply_channel_with_cap},
  shard_owner_core,
};
use crate::error::{Error, Result};

const TAKEOVER_MAX_WORKERS: usize = 4;
const TAKEOVER_BUDGET: Duration = Duration::from_millis(DEFAULT_LEASE_TTL_MS + 5_000);
const TAKEOVER_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const TAKEOVER_DOWN_OWNER_BACKOFF_INIT: Duration = Duration::from_millis(150);
const TAKEOVER_DOWN_OWNER_BACKOFF_MAX: Duration = Duration::from_millis(500);

#[derive(Default)]
struct TakeoverPool {
  queue: VecDeque<u64>,
  inflight: HashSet<u64>,
  active_workers: usize,
}

struct TakeoverWorkerGuard {
  pool: Rc<RefCell<TakeoverPool>>,
}

impl Drop for TakeoverWorkerGuard {
  fn drop(&mut self) {
    let mut p = self.pool.borrow_mut();
    p.active_workers = p.active_workers.saturating_sub(1);
  }
}

struct InflightTakeoverGuard {
  sid: u64,
  pool: Rc<RefCell<TakeoverPool>>,
}

impl Drop for InflightTakeoverGuard {
  fn drop(&mut self) {
    self.pool.borrow_mut().inflight.remove(&self.sid);
  }
}

fn collect_local_takeover_candidates(
  spi_node: NodeId,
  sc: u32,
  snap: &TopoSnapshot,
  known_ov: &HashMap<u64, NodeId>,
  orphan_sids: &BTreeSet<u64>,
) -> Vec<u64> {
  let Ok(mut router) = ClusterRouter::new(spi_node, sc, TopoView::default()) else {
    return Vec::new();
  };
  if router.install_snapshot(snap).is_err() {
    return Vec::new();
  }
  let mut out = Vec::new();
  for &sid in orphan_sids {
    if sid >= u64::from(sc) || known_ov.contains_key(&sid) {
      continue;
    }
    if let Ok(target) = router.route_shard(ShardId::new(sid), DeadlineMs(0))
      && target.is_local
    {
      out.push(sid);
    }
  }
  out
}

async fn attempt_takeover_shard(spi_node: NodeId, mesh: &KvNodeMesh, stop: &Shutdown, sid: u64) {
  let Ok(start_ns) = try_now_ns() else {
    return;
  };
  let deadline_ns =
    start_ns.saturating_add(u64::try_from(TAKEOVER_BUDGET.as_nanos()).unwrap_or(u64::MAX));
  let deadline = Deadline::Ns(deadline_ns);
  let mut retry_backoff =
    ExpBackoff::from_duration(TAKEOVER_RETRY_BACKOFF, TAKEOVER_DOWN_OWNER_BACKOFF_MAX).state();
  let mut down_backoff = ExpBackoff::from_duration(
    TAKEOVER_DOWN_OWNER_BACKOFF_INIT,
    TAKEOVER_DOWN_OWNER_BACKOFF_MAX,
  )
  .state();

  loop {
    if stop.hit() || try_now_ns().map_or(true, |now_ns| now_ns >= deadline_ns) {
      break;
    }
    let Ok(Some((cur_owner, None))) = mesh.topo.shard_owner(ShardId::new(sid)).await else {
      break;
    };
    if cur_owner != spi_node || mesh.lookup_shard_owner(sid).await.is_some() {
      break;
    }
    let owner_core = shard_owner_core(sid, mesh.total_cores);
    let Some(ctrl_tx) = mesh.ctrl_tx_li.get(owner_core) else {
      break;
    };
    let (rtx, rrx) =
      pooled_raw_reply_channel_with_cap::<StdResult<u64, AcquireErr>>(COLD_REPLY_POOL_CAP);
    if !matches!(
      select(
        stop.wait(),
        timeout_at(
          deadline,
          ctrl_tx.send(CoreLeaseCmd::Acquire {
            shard_id: sid,
            reply: rtx,
          }),
        ),
      )
      .await,
      Either::Right(Ok(Ok(())))
    ) {
      break;
    }
    match select(stop.wait(), timeout_at(deadline, rrx)).await {
      Either::Right(Ok(Ok(Ok(_)))) => break,
      Either::Right(Ok(Ok(Err(AcquireErr::HeldByPeer { owner, .. })))) => {
        let Ok((_, _, snap)) = mesh.topo.build_snapshot().await else {
          break;
        };
        let owner_state = snap
          .member_li
          .iter()
          .find(|m| m.id == NodeId(owner))
          .map(|m| m.state);
        if !matches!(owner_state, Some(MemberState::Down | MemberState::Draining)) {
          break;
        }
        let rem =
          Duration::from_nanos(deadline_ns.saturating_sub(try_now_ns().unwrap_or(deadline_ns)));
        let wait_dur = if owner_state == Some(MemberState::Draining) {
          Duration::from_millis(25).min(rem)
        } else {
          down_backoff.next_equal_jitter().min(rem)
        };
        if rem.is_zero() || matches!(select(stop.wait(), sleep(wait_dur)).await, Either::Left(())) {
          break;
        }
      }
      Either::Right(Ok(Ok(Err(err)))) if err.is_retryable_when_owner(true) => {
        let rem =
          Duration::from_nanos(deadline_ns.saturating_sub(try_now_ns().unwrap_or(deadline_ns)));
        if rem.is_zero()
          || matches!(
            select(
              stop.wait(),
              sleep(retry_backoff.next_equal_jitter().min(rem))
            )
            .await,
            Either::Left(())
          )
        {
          break;
        }
      }
      _ => break,
    }
  }
}

fn dispatch_bounded_takeovers(
  spi_node: NodeId,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
  pool: &Rc<RefCell<TakeoverPool>>,
  candidates: Vec<u64>,
) {
  let spawn_cnt = {
    let mut p = pool.borrow_mut();
    for sid in candidates {
      if p.inflight.insert(sid) {
        p.queue.push_back(sid);
      }
    }
    let want = p
      .queue
      .len()
      .min(TAKEOVER_MAX_WORKERS)
      .saturating_sub(p.active_workers);
    p.active_workers = p.active_workers.saturating_add(want);
    want
  };
  for _ in 0..spawn_cnt {
    let (t_mesh, t_stop, t_pool) = (mesh.clone(), stop.clone(), Rc::clone(pool));
    if try_spawn_local_in(
      BACKGROUND_GROUP,
      cold_pin(move || async move {
        let _wguard = TakeoverWorkerGuard {
          pool: Rc::clone(&t_pool),
        };
        loop {
          if t_stop.hit() {
            break;
          }
          let next_sid = t_pool.borrow_mut().queue.pop_front();
          let Some(sid) = next_sid else {
            break;
          };
          let _sguard = InflightTakeoverGuard {
            sid,
            pool: Rc::clone(&t_pool),
          };
          attempt_takeover_shard(spi_node, &t_mesh, &t_stop, sid).await;
        }
      }),
    )
    .is_err()
    {
      let mut p = pool.borrow_mut();
      p.active_workers = p.active_workers.saturating_sub(1);
    }
  }
}

type CachedRouteSnap = (u32, HashMap<u64, NodeId>, TopoSnapshot, bool);

pub(super) fn spawn_orphan_takeover_watcher(
  spi_node: NodeId,
  mesh: KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (w_stop, pool) = (stop.clone(), Rc::new(RefCell::new(TakeoverPool::default())));
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut last_ver = 0_u64;
      let (mut known_active, mut down_set, mut last_owner, mut orphan_sids) = (
        HashSet::new(),
        HashSet::new(),
        HashMap::<u64, NodeId>::new(),
        BTreeSet::<u64>::new(),
      );
      let mut last_snap: Option<CachedRouteSnap> = None;
      loop {
        if w_stop.hit() {
          break;
        }
        let wait_dur = if orphan_sids.is_empty() {
          Duration::from_secs(30)
        } else {
          Duration::from_millis(500)
        };
        if matches!(
          select(w_stop.wait(), mesh.topo.wait_for_update(last_ver, wait_dur)).await,
          Either::Left(())
        ) {
          break;
        }
        let Ok((_, sc, snap)) = mesh.topo.build_snapshot().await else {
          break;
        };
        if snap.ver.0 > last_ver {
          last_ver = snap.ver.0;
          for m in &snap.member_li {
            if m.id == spi_node {
              continue;
            }
            if matches!(m.state, MemberState::Down | MemberState::Draining) {
              let _ = down_set.insert(m.id);
              known_active.remove(&m.id);
            } else {
              down_set.remove(&m.id);
              known_active.insert(m.id);
            }
          }
          let mut cur_ov = HashMap::with_capacity(snap.shard_override_li.len());
          for &(shard, ov, _) in &snap.shard_override_li {
            cur_ov.insert(shard.0, ov.owner);
            last_owner.insert(shard.0, ov.owner);
            orphan_sids.remove(&shard.0);
          }
          let mut resolved = Vec::new();
          for (&sid, &prev) in &last_owner {
            if !cur_ov.contains_key(&sid)
              && (prev == spi_node || down_set.contains(&prev) || !known_active.contains(&prev))
            {
              if prev != spi_node {
                orphan_sids.insert(sid);
              }
              resolved.push(sid);
            }
          }
          for sid in resolved {
            last_owner.remove(&sid);
          }
          let self_active = snap.member_li.iter().any(|m| {
            m.id == spi_node
              && m.state == MemberState::Active
              && m.is_role_routable(NodeRoleMask::DATA)
          });
          last_snap = Some((sc, cur_ov, snap, self_active));
        }
        let Some((sc, ref cur_ov, ref snap, self_active)) = last_snap else {
          continue;
        };
        if !self_active || orphan_sids.is_empty() {
          continue;
        }
        let mut owned = Vec::new();
        for &sid in &orphan_sids {
          if mesh.lookup_shard_owner(sid).await.is_some() {
            owned.push(sid);
          }
        }
        for sid in owned {
          orphan_sids.remove(&sid);
        }
        if orphan_sids.is_empty() {
          continue;
        }
        let candidates =
          collect_local_takeover_candidates(spi_node, sc, snap, cur_ov, &orphan_sids);
        dispatch_bounded_takeovers(spi_node, &mesh, &w_stop, &pool, candidates);
      }
      pool.borrow_mut().queue.clear();
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn orphan takeover watcher: {err}")))
}

async fn dispatch_drain_cmd(
  sc_mesh: &KvNodeMesh,
  shard_id: u64,
  expected_owner: u64,
  expected_epoch: u64,
  redirect: Option<Option<u64>>,
  reply: MAsyncTx<mpmc::One<Result<u64>>>,
) {
  if expected_owner == 0 || expected_epoch == 0 {
    let _ = reply.try_send(Err(Error::Invalid(format!(
      "shard {shard_id} drain requires non-zero owner and epoch"
    ))));
    return;
  }
  if let Some(c) = sc_mesh.lookup_shard_owner(shard_id).await
    && let Some(tx) = sc_mesh.ctrl_tx_li.get(c)
  {
    let reply_fallback = reply.clone();
    if tx
      .try_send(CoreLeaseCmd::Drain {
        shard_id,
        expected_owner,
        expected_epoch,
        redirect,
        reply,
      })
      .is_err()
    {
      let _ = reply_fallback.try_send(Err(Error::Server(format!(
        "shard {shard_id} drain control queue busy or closed on core {c}"
      ))));
    }
  } else {
    let _ = reply.try_send(Err(Error::Invalid(format!(
      "shard {shard_id} not held on this node"
    ))));
  }
}

pub fn spawn_shard_ctrl_router(mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let (sc_rx, sc_mesh, sc_stop) = (mesh.shard_ctrl_rx.clone(), mesh.clone(), stop.clone());
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      while let Either::Right(Ok(cmd)) = select(sc_stop.wait(), sc_rx.recv()).await {
      let on_demand = matches!(&cmd, NodeShardCtrlCmd::AcquireOnDemand { .. });
      match cmd {
        NodeShardCtrlCmd::Drain {
          shard_id,
          expected_owner,
          expected_epoch,
          reply,
        } => {
          dispatch_drain_cmd(
            &sc_mesh,
            shard_id,
            expected_owner,
            expected_epoch,
            None,
            reply,
          )
          .await;
        }
        NodeShardCtrlCmd::DrainTo {
          shard_id,
          expected_owner,
          expected_epoch,
          target_owner,
          reply,
        } => {
          dispatch_drain_cmd(
            &sc_mesh,
            shard_id,
            expected_owner,
            expected_epoch,
            Some(target_owner),
            reply,
          )
          .await;
        }
        NodeShardCtrlCmd::Acquire { shard_id, reply }
        | NodeShardCtrlCmd::AcquireOnDemand { shard_id, reply } => {
          let c = shard_owner_core(shard_id, sc_mesh.total_cores);
          if let Some(tx) = sc_mesh.ctrl_tx_li.get(c) {
            let reply_slot = Rc::new(RefCell::new(Some(reply)));
            let (acq_tx, acq_rx) =
              pooled_raw_reply_channel_with_cap::<StdResult<u64, AcquireErr>>(COLD_REPLY_POOL_CAP);
            let acquire = if on_demand {
              CoreLeaseCmd::AcquireOnDemand {
                shard_id,
                reply: acq_tx,
              }
            } else {
              CoreLeaseCmd::Acquire {
                shard_id,
                reply: acq_tx,
              }
            };
            if tx.try_send(acquire).is_err() {
              if let Some(reply) = reply_slot.borrow_mut().take() {
                let _ = reply.try_send(Err(Error::Server(format!(
                  "shard {shard_id} acquire control queue busy or closed on core {c}"
                ))));
              }
            } else {
              let reply_task = Rc::clone(&reply_slot);
              if let Err(err) = try_spawn_local_in(
                BACKGROUND_GROUP,
                cold_pin(move || async move {
                  let res = match acq_rx.await {
                    Ok(Ok(ep)) => Ok(ep),
                    Ok(Err(err)) => Err(Error::Server(err.to_string())),
                    Err(_) => Err(Error::Server(String::from("shard acquire reply dropped"))),
                  };
                  if let Some(reply) = reply_task.borrow_mut().take() {
                    let _ = reply.try_send(res);
                  }
                }),
              ) && let Some(reply) = reply_slot.borrow_mut().take()
              {
                let _ = reply.try_send(Err(Error::Server(format!(
                  "failed to spawn shard acquire waiter: {err}"
                ))));
              }
            }
          } else {
            let _ = reply.try_send(Err(Error::Server(String::from(
              "no core available for shard acquire",
            ))));
          }
        }
      }
    }
    while let Ok(cmd) = sc_rx.try_recv() {
      drop(cmd);
    }
    Ok(())
  }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn shard ctrl router: {err}")))
}

fn dedupe_listen_addrs(addrs: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
  let mut seen = HashSet::new();
  let mut out = Vec::new();
  for addr in addrs {
    if seen.insert(addr) {
      out.push(addr);
    }
  }
  out
}

/// Endpoint binding parameters for the peer KV RPC multipath server.
pub(in crate::server) struct KvRpcMultipathSpec<'a> {
  pub(in crate::server) core_idx: usize,
  pub(in crate::server) peer_base_li: &'a [SocketAddr],
  pub(in crate::server) witness_backed: bool,
}

/// Endpoint and optional peer mTLS binding parameters for the peer KV RPC multipath server.
pub(in crate::server) struct KvRpcMultipathMtlsSpec<'a> {
  pub(in crate::server) base: KvRpcMultipathSpec<'a>,
  pub(in crate::server) peer_mtls: Option<&'a ResolvedPeerMtlsCfg>,
  pub(in crate::server) endpoints: Option<&'a NodeEndpointSet>,
}

impl<'a> From<KvRpcMultipathSpec<'a>> for KvRpcMultipathMtlsSpec<'a> {
  fn from(base: KvRpcMultipathSpec<'a>) -> Self {
    Self {
      base,
      peer_mtls: None,
      endpoints: None,
    }
  }
}

impl<'a> KvRpcMultipathSpec<'a> {
  /// Attaches peer mTLS credentials and advertised endpoint metadata for mixed-mode binding.
  #[must_use]
  pub(in crate::server) fn with_peer_mtls(
    self,
    peer_mtls: Option<&'a ResolvedPeerMtlsCfg>,
    endpoints: Option<&'a NodeEndpointSet>,
  ) -> KvRpcMultipathMtlsSpec<'a> {
    KvRpcMultipathMtlsSpec {
      base: self,
      peer_mtls,
      endpoints,
    }
  }
}

/// Binds the peer KV RPC server across every configured peer listen address.
pub(in crate::server) fn spawn_kv_rpc_server_multipath<'a, D: UdpDriver + 'static>(
  spec: impl Into<KvRpcMultipathMtlsSpec<'a>>,
  net: DriverNetCore<D>,
  dispatch: NodeCoreKvDispatch,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let KvRpcMultipathMtlsSpec {
    base: KvRpcMultipathSpec {
      core_idx,
      peer_base_li,
      witness_backed,
    },
    peer_mtls,
    endpoints,
  } = spec.into();
  let kv_addrs = dedupe_listen_addrs(
    peer_base_li
      .iter()
      .copied()
      .map(|base| offset_peer_addr(base, 0)),
  );
  if kv_addrs.is_empty() {
    return Err(Error::Invalid(String::from(
      "kv rpc multipath bind requires at least one peer_listen address",
    )));
  }
  let handler = NodePeerRpcHandler::new(
    KvRpcHandler::new(dispatch),
    mesh.topo.clone(),
    Some(mesh.shard_ctrl_tx.clone()),
  );
  let handler = if witness_backed {
    handler.read_only_topology()
  } else {
    handler
  };
  let task_stop = stop.clone();
  #[cfg(feature = "quic-mtls")]
  let srv = {
    let transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
    let split = transport.split_service_listen_addrs(&kv_addrs, endpoints, 0, true)?;
    transport.bind_peer_server(net, &split, ServerLimits::default())?
  };
  #[cfg(not(feature = "quic-mtls"))]
  let srv = {
    if peer_mtls.is_some() {
      return Err(Error::Invalid(String::from(
        "peer_mtls requires the `quic-mtls` feature",
      )));
    }
    let has_public = kv_addrs.iter().any(|&addr| {
      let nc = endpoints
        .and_then(|set| set.iter().find(|ep| ep.addr == addr))
        .map_or_else(|| infer_net_class(addr.ip()), |ep| ep.net_class);
      nc == SpiNetClass::Public
    });
    if has_public {
      return Err(Error::Invalid(String::from(
        "NetClass::Public peer endpoints require the `quic-mtls` feature",
      )));
    }
    let set = PlainEndpointSet::bind_all(net, &kv_addrs, plain_cfg(core_idx)).map_err(|err| {
      Error::Server(format!(
        "kv rpc multipath bind `{kv_addrs:?}` failed: {err}"
      ))
    })?;
    RpcSetServer::new(set)
  };
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let mut serve = pin!(srv.serve(handler));
      match select(task_stop.wait(), &mut serve).await {
        Either::Left(()) => {
          srv.begin_drain();
          serve
            .await
            .map_err(|err| Error::Server(format!("kv rpc serve failed: {err}")))?;
          drain_rpc_server(&srv).await;
          hio_exec::yield_now().await;
          Ok(())
        }
        Either::Right(res) => {
          res.map_err(|err| Error::Server(format!("kv rpc serve failed: {err}")))
        }
      }
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn kv rpc server: {err}")))
}

pub enum KvMeshCmd {
  RegisterShard {
    shard_id: u64,
    core_idx: usize,
  },
  RemoveShard {
    shard_id: u64,
  },
  RemoveShardIfCore {
    shard_id: u64,
    core_idx: usize,
  },
  MarkDrained {
    shard_id: u64,
    epoch: u64,
  },
  IsDrained {
    shard_id: u64,
    current_epoch: Option<u64>,
    reply: KvReply<bool>,
  },
  LookupShard {
    shard_id: u64,
    reply: KvReply<Option<usize>>,
  },
  LookupCount {
    reply: MAsyncTx<mpmc::One<u64>>,
  },
  MarkCoreReady,
  WaitAllReady {
    reply: MAsyncTx<mpmc::One<()>>,
  },
}

pub fn spawn_kv_mesh_actor(
  total_cores: usize,
  rx: MAsyncRx<mpmc::Ring<KvMeshCmd>>,
  stopped_tx: Option<CloseHandle<mpmc::Null>>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let actor_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      let _stop_guard = stopped_tx;
      let (mut shard_core_li, mut drained_shard_li, mut ready_cores, mut lookup_cnt) =
        (HashMap::new(), HashMap::new(), 0_usize, 0_u64);
      let mut waiter_li: Vec<MAsyncTx<mpmc::One<()>>> = Vec::new();
      while let Either::Right(Ok(cmd)) = select(actor_stop.wait(), rx.recv()).await {
        match cmd {
          KvMeshCmd::RegisterShard { shard_id, core_idx } => {
            drained_shard_li.remove(&shard_id);
            shard_core_li.insert(shard_id, core_idx);
          }
          KvMeshCmd::RemoveShard { shard_id } => {
            shard_core_li.remove(&shard_id);
          }
          KvMeshCmd::RemoveShardIfCore { shard_id, core_idx } => {
            if shard_core_li.get(&shard_id).copied() == Some(core_idx) {
              shard_core_li.remove(&shard_id);
            }
          }
          KvMeshCmd::MarkDrained { shard_id, epoch } => {
            shard_core_li.remove(&shard_id);
            drained_shard_li.insert(shard_id, epoch);
          }
          KvMeshCmd::IsDrained {
            shard_id,
            current_epoch,
            reply,
          } => {
            let drained = drained_shard_li
              .get(&shard_id)
              .is_some_and(|&de| current_epoch.is_none_or(|ep| ep <= de));
            let _ = reply.try_send(Ok(drained));
          }
          KvMeshCmd::LookupShard { shard_id, reply } => {
            lookup_cnt = lookup_cnt.saturating_add(1);
            let _ = reply.try_send(Ok(shard_core_li.get(&shard_id).copied()));
          }
          KvMeshCmd::LookupCount { reply } => {
            let _ = reply.try_send(lookup_cnt);
          }
          KvMeshCmd::MarkCoreReady => {
            ready_cores = ready_cores.saturating_add(1);
            if ready_cores >= total_cores {
              waiter_li.drain(..).for_each(|w| {
                let _ = w.try_send(());
              });
            }
          }
          KvMeshCmd::WaitAllReady { reply } => {
            if ready_cores >= total_cores {
              let _ = reply.try_send(());
            } else {
              waiter_li.push(reply);
            }
          }
        }
      }
      drop(_stop_guard);
      while rx.try_recv().is_ok() {}
      waiter_li.clear();
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn kv mesh actor: {err}")))
}
