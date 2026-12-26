//! Shard orphan takeover watcher, shard control router, and peer KV RPC server.

use core::{cell::RefCell, mem, pin::pin, time::Duration};
use std::{
  collections::{BTreeSet, VecDeque},
  net::SocketAddr,
  rc::Rc,
  time::Instant,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{TopoSnapshot, TopoView};
use anydb_kv_rpc::KvRpcHandler;
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
use hio::{Either, current_net_core, select, time::sleep, try_spawn_local_in};
use hio_chan::mpmc;
use hio_exec::{Deadline, timeout_at};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcServer;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{
    bootstrap::ListenerHandle,
    node::plain_cfg,
    node_kv::{AcquireErr, CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh, kv_service_peer_addr},
    node_topo::{NodePeerRpcHandler, NodeShardCtrlCmd},
    sched::BACKGROUND_GROUP,
  },
  dispatch::NodeCoreKvDispatch,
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
  let deadline_at = Instant::now() + TAKEOVER_BUDGET;
  let deadline = Deadline::Instant(deadline_at);
  let mut retry_backoff = TAKEOVER_RETRY_BACKOFF;
  let mut down_backoff = TAKEOVER_DOWN_OWNER_BACKOFF_INIT;

  loop {
    if stop.hit() || Instant::now() >= deadline_at {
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
    let (rtx, rrx) = mpmc::one_async();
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
    match select(stop.wait(), timeout_at(deadline, rrx.recv())).await {
      Either::Right(Ok(Ok(Ok(_)))) => break,
      Either::Right(Ok(Ok(Err(AcquireErr::HeldByPeer { owner, .. })))) => {
        let Ok((_, _, snap)) = mesh.topo.build_snapshot().await else {
          break;
        };
        let owner_down = snap.member_li.iter().any(|m| {
          m.id == NodeId(owner) && matches!(m.state, MemberState::Down | MemberState::Draining)
        });
        if !owner_down {
          break;
        }
        let rem = deadline_at.saturating_duration_since(Instant::now());
        if rem.is_zero()
          || matches!(
            select(stop.wait(), sleep(down_backoff.min(rem))).await,
            Either::Left(())
          )
        {
          break;
        }
        down_backoff = down_backoff
          .saturating_mul(2)
          .min(TAKEOVER_DOWN_OWNER_BACKOFF_MAX);
      }
      Either::Right(Ok(Ok(Err(err)))) if err.is_retryable_when_owner(true) => {
        let rem = deadline_at.saturating_duration_since(Instant::now());
        if rem.is_zero()
          || matches!(
            select(stop.wait(), sleep(retry_backoff.min(rem))).await,
            Either::Left(())
          )
        {
          break;
        }
        retry_backoff = retry_backoff
          .saturating_mul(2)
          .min(TAKEOVER_DOWN_OWNER_BACKOFF_MAX);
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
    if try_spawn_local_in(BACKGROUND_GROUP, async move {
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
    })
    .is_err()
    {
      let mut p = pool.borrow_mut();
      p.active_workers = p.active_workers.saturating_sub(1);
    }
  }
}

pub(super) fn spawn_orphan_takeover_watcher(
  spi_node: NodeId,
  mesh: KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (w_stop, pool) = (stop.clone(), Rc::new(RefCell::new(TakeoverPool::default())));
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut last_ver = 0_u64;
    let (mut known_active, mut down_set, mut known_ov, mut orphan_sids) = (
      HashSet::new(),
      HashSet::new(),
      HashMap::<u64, NodeId>::new(),
      BTreeSet::<u64>::new(),
    );
    loop {
      if w_stop.hit() {
        break;
      }
      if matches!(
        select(
          w_stop.wait(),
          mesh.topo.wait_for_update(last_ver, Duration::from_secs(30))
        )
        .await,
        Either::Left(())
      ) {
        break;
      }
      let Ok((_, sc, snap)) = mesh.topo.build_snapshot().await else {
        break;
      };
      if snap.ver.0 <= last_ver {
        continue;
      }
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
      }
      for (sid, &prev) in &known_ov {
        if prev != spi_node
          && !cur_ov.contains_key(sid)
          && (down_set.contains(&prev) || !known_active.contains(&prev))
        {
          orphan_sids.insert(*sid);
        }
      }
      known_ov = cur_ov;
      let self_active = snap.member_li.iter().any(|m| {
        m.id == spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
      });
      if !self_active || orphan_sids.is_empty() {
        continue;
      }
      let take_set = mem::take(&mut orphan_sids);
      let candidates = collect_local_takeover_candidates(spi_node, sc, &snap, &known_ov, &take_set);
      dispatch_bounded_takeovers(spi_node, &mesh, &w_stop, &pool, candidates);
    }
    pool.borrow_mut().queue.clear();
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn orphan takeover watcher: {err}")))
}

pub fn spawn_shard_ctrl_router(mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let (sc_rx, sc_mesh, sc_stop) = (mesh.shard_ctrl_rx.clone(), mesh.clone(), stop.clone());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(sc_stop.wait(), sc_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(NodeShardCtrlCmd::Drain {
          shard_id,
          expected_owner,
          expected_epoch,
          reply,
        })) => {
          if let Some(c) = sc_mesh.lookup_shard_owner(shard_id).await
            && let Some(tx) = sc_mesh.ctrl_tx_li.get(c)
          {
            let reply_fallback = reply.clone();
            if tx
              .try_send(CoreLeaseCmd::Drain {
                shard_id,
                expected_owner,
                expected_epoch,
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
        Either::Right(Ok(NodeShardCtrlCmd::Acquire { shard_id, reply })) => {
          let c = shard_owner_core(shard_id, sc_mesh.total_cores);
          if let Some(tx) = sc_mesh.ctrl_tx_li.get(c) {
            let reply_fallback = reply.clone();
            let (acq_tx, acq_rx) = mpmc::one_async();
            if tx
              .try_send(CoreLeaseCmd::Acquire {
                shard_id,
                reply: acq_tx,
              })
              .is_err()
            {
              let _ = reply_fallback.try_send(Err(Error::Server(format!(
                "shard {shard_id} acquire control queue busy or closed on core {c}"
              ))));
            } else if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
              let res = match acq_rx.recv().await {
                Ok(Ok(ep)) => Ok(ep),
                Ok(Err(err)) => Err(Error::Server(err.to_string())),
                Err(_) => Err(Error::Server(String::from("shard acquire reply dropped"))),
              };
              let _ = reply.try_send(res);
            }) {
              let _ = reply_fallback.try_send(Err(Error::Server(format!(
                "failed to spawn shard acquire waiter: {err}"
              ))));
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
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard ctrl router: {err}")))
}

pub fn spawn_kv_rpc_server(
  core_idx: usize,
  peer_base: SocketAddr,
  dispatch: NodeCoreKvDispatch,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let kv_addr = kv_service_peer_addr(peer_base, 0);
  let ep = PlainEndpoint::bind(current_net_core(), kv_addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("kv rpc bind `{kv_addr}` failed: {err}")))?;
  let handler = NodePeerRpcHandler::new(
    KvRpcHandler::new(dispatch),
    mesh.topo.clone(),
    Some(mesh.shard_ctrl_tx.clone()),
  );
  let (srv, task_stop) = (RpcServer::new(ep), stop.clone());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut serve = pin!(srv.serve(handler));
    match select(task_stop.wait(), &mut serve).await {
      Either::Left(()) => {
        srv.begin_drain();
        serve
          .await
          .map_err(|err| Error::Server(format!("kv rpc serve failed: {err}")))?;
        let metrics = srv.metrics();
        if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
          let _ = hio_exec::timeout(Duration::from_secs(5), async {
            while srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 {
              sleep(Duration::from_millis(2)).await;
            }
          })
          .await;
          hio::yield_now().await;
        }
        Ok(())
      }
      Either::Right(res) => res.map_err(|err| Error::Server(format!("kv rpc serve failed: {err}"))),
    }
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv rpc server: {err}")))
}
