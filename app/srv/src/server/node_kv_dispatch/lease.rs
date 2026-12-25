//! Per-core shard lease renewal, orphan takeover watcher, control router, and KV RPC server.

use core::{cell::RefCell, pin::pin, result::Result as CoreResult, time::Duration};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};

use anydb_kv_rpc::KvRpcHandler;
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi, MemberState, NodeRoleMask};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{Either, current_net_core, select, time::sleep, try_spawn_local_in};
use hio_chan::{MAsyncRx, RecvErr, mpmc};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcServer;
use hio_sync::Semaphore;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{
    bootstrap::ListenerHandle,
    node::plain_cfg,
    node_kv::{AcquireErr, CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh, kv_service_peer_addr},
    node_topo::{
      NodePeerRpcHandler, NodeShardCtrlCmd, NodeTopoCoord, SeedConnCache,
      sync_shard_grant_to_seeds_cached,
    },
    sched::BACKGROUND_GROUP,
  },
  dispatch::{NodeCoreKvDispatch, NodeShardMgr},
  mailbox::OwnedSemPermit,
};
use crate::error::{Error, Result};

pub struct LeaseRenewArgs<L> {
  pub core_idx: usize,
  pub spi_node: NodeId,
  pub mesh: KvNodeMesh,
  pub mgr: NodeShardMgr,
  pub grant_li: BTreeMap<u64, LeaseGrant>,
  pub lease_client: L,
  pub renew_seed_li: Vec<SocketAddr>,
}

async fn sync_grant_topo(
  seed_cache: &mut SeedConnCache,
  seed_li: &[SocketAddr],
  core_idx: usize,
  topo: &NodeTopoCoord,
  grant: (u64, u64, u64),
  remove: bool,
) -> Result<()> {
  let (shard_id, owner, epoch) = grant;
  if !seed_li.is_empty() {
    let (sc, snap) =
      sync_shard_grant_to_seeds_cached(seed_cache, seed_li, core_idx, grant, remove).await?;
    topo.merge_snapshot(sc, snap).await;
  } else if remove {
    topo
      .remove_shard_grant(ShardId::new(shard_id), NodeId::new(owner))
      .await;
  } else {
    topo
      .upsert_shard_grant(
        ShardId::new(shard_id),
        NodeId::new(owner),
        Epoch::new(epoch),
      )
      .await;
  }
  Ok(())
}

async fn wait_ctrl_or_deadline(
  stop: &Shutdown,
  ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>,
  next_renew_at: Option<Instant>,
) -> Either<(), Either<CoreResult<CoreLeaseCmd, RecvErr>, ()>> {
  match next_renew_at {
    Some(dl) => {
      select(
        stop.wait(),
        select(
          ctrl_rx.recv(),
          sleep(dl.saturating_duration_since(Instant::now())),
        ),
      )
      .await
    }
    None => match select(stop.wait(), ctrl_rx.recv()).await {
      Either::Left(()) => Either::Left(()),
      Either::Right(res) => Either::Right(Either::Left(res)),
    },
  }
}

fn is_terminal_lease_err(err: &DriverErr) -> bool {
  matches!(
    err,
    DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_)
  )
}

struct LeaseCtrlCtx<'a, L> {
  core_idx: usize,
  spi_node: NodeId,
  mesh: &'a KvNodeMesh,
  mgr: &'a NodeShardMgr,
  active_grant_li: &'a mut BTreeMap<u64, LeaseGrant>,
  lease_client: &'a mut L,
  renew_seed_li: &'a [SocketAddr],
  seed_cache: &'a mut SeedConnCache,
  next_renew_at: &'a mut Option<Instant>,
  renew_step: Duration,
}

fn should_retry_acquire(err: &DriverErr) -> bool {
  matches!(err, DriverErr::NotLeader { .. } | DriverErr::LeaseExpired)
}

async fn exec_lease_ctrl_cmd<L: LeaseSpi>(ctx: &mut LeaseCtrlCtx<'_, L>, cmd: CoreLeaseCmd) {
  match cmd {
    CoreLeaseCmd::Drain {
      shard_id,
      expected_owner,
      expected_epoch,
      reply,
    } => {
      let res = if expected_owner.is_some_and(|o| o != ctx.spi_node.0) {
        Err(Error::Invalid(format!(
          "shard {shard_id} drain owner mismatch: expected {expected_owner:?}, local {}",
          ctx.spi_node.0
        )))
      } else {
        match ctx.active_grant_li.get(&shard_id).copied() {
          Some(grant) if expected_epoch.is_some_and(|exp| grant.epoch.0 != exp) => {
            Err(Error::Invalid(format!(
              "shard {shard_id} stale drain epoch: expected {expected_epoch:?}, current {}",
              grant.epoch.0
            )))
          }
          Some(grant) => match ctx.lease_client.revoke(grant).await {
            Ok(())
            | Err(
              DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_),
            ) => {
              ctx.active_grant_li.remove(&shard_id);
              ctx.mesh.mark_shard_drained(shard_id).await;
              sync_grant_topo(
                ctx.seed_cache,
                ctx.renew_seed_li,
                ctx.core_idx,
                &ctx.mesh.topo,
                (shard_id, ctx.spi_node.0, grant.epoch.0),
                true,
              )
              .await
              .map(|()| grant.epoch.0)
            }
            Err(err) => Err(Error::Server(format!(
              "shard `{shard_id}` revoke failed: {err}"
            ))),
          },
          None => Err(Error::Invalid(format!(
            "shard {shard_id} not held on core {}",
            ctx.core_idx
          ))),
        }
      };
      if ctx.active_grant_li.is_empty() {
        *ctx.next_renew_at = None;
      }
      let _ = reply.try_send(res);
    }
    CoreLeaseCmd::Acquire { shard_id, reply } => {
      let sid = ShardId::new(shard_id);
      let live_cur = ctx.active_grant_li.get(&shard_id).copied().filter(|cur| {
        ctx.mgr.engine_live(sid).is_ok() && ctx.mgr.lease(sid).is_some_and(|l| l.epoch == cur.epoch)
      });
      let res = if let Some(cur) = live_cur {
        Ok(cur.epoch.0)
      } else {
        if ctx.active_grant_li.remove(&shard_id).is_some() {
          ctx.mesh.remove_shard_owner(shard_id).await;
          if ctx.renew_seed_li.is_empty() {
            ctx.mesh.topo.remove_shard_grant(sid, ctx.spi_node).await;
          }
        }
        let mut acq = ctx.lease_client.acquire(sid).await;
        if acq.as_ref().is_err_and(should_retry_acquire) {
          sleep(Duration::from_millis(25)).await;
          acq = ctx.lease_client.acquire(sid).await;
        }
        match acq {
          Ok(grant) => {
            ctx.mesh.register_shard_owner(shard_id, ctx.core_idx).await;
            let ep = grant.epoch.0;
            ctx.active_grant_li.insert(shard_id, grant);
            if ctx.next_renew_at.is_none() {
              *ctx.next_renew_at = Some(Instant::now() + ctx.renew_step);
            }
            sync_grant_topo(
              ctx.seed_cache,
              ctx.renew_seed_li,
              ctx.core_idx,
              &ctx.mesh.topo,
              (shard_id, grant.owner.0, ep),
              false,
            )
            .await
            .map(|()| ep)
            .map_err(|err| AcquireErr::from_srv_err(shard_id, err))
          }
          Err(err) => Err(AcquireErr::from_driver(shard_id, &err)),
        }
      };
      let _ = reply.try_send(res);
    }
  }
}

struct InflightTakeoverGuard {
  sid: u64,
  set: Rc<RefCell<HashSet<u64>>>,
}
impl Drop for InflightTakeoverGuard {
  fn drop(&mut self) {
    self.set.borrow_mut().remove(&self.sid);
  }
}

fn spawn_orphan_takeover_watcher(
  spi_node: NodeId,
  mesh: KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (w_stop, inflight, sem) = (
    stop.clone(),
    Rc::new(RefCell::new(HashSet::<u64>::new())),
    Rc::new(Semaphore::new(4)),
  );
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let (mut last_ver, mut pending_scan) = (0_u64, false);
    let (mut known_active, mut down_set, mut known_ov) = (
      HashSet::new(),
      HashSet::new(),
      HashMap::<u64, NodeId>::new(),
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
      let mut newly_down = false;
      for m in &snap.member_li {
        if m.id == spi_node {
          continue;
        }
        if m.state == MemberState::Down {
          if known_active.contains(&m.id) && down_set.insert(m.id) {
            newly_down = true;
          }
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
      let cleared_down = known_ov.iter().any(|(sid, &prev)| {
        prev != spi_node
          && !cur_ov.contains_key(sid)
          && (down_set.contains(&prev) || !known_active.contains(&prev))
      });
      known_ov = cur_ov;
      if newly_down || cleared_down {
        pending_scan = true;
      }
      let self_active = snap.member_li.iter().any(|m| {
        m.id == spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
      });
      if !self_active || !pending_scan {
        continue;
      }
      pending_scan = false;
      for sid in 0..u64::from(sc) {
        if known_ov.contains_key(&sid) || inflight.borrow().contains(&sid) {
          continue;
        }
        let Ok(Some((owner, None))) = mesh.topo.shard_owner(ShardId::new(sid)).await else {
          continue;
        };
        if owner != spi_node || mesh.lookup_shard_owner(sid).await.is_some() {
          continue;
        }
        let Some(ctrl_tx) = mesh
          .ctrl_tx_li
          .get(usize::try_from(sid).unwrap_or(0) % mesh.total_cores.max(1))
          .cloned()
        else {
          continue;
        };
        inflight.borrow_mut().insert(sid);
        let (t_mesh, t_stop, t_set, t_sem) = (
          mesh.clone(),
          w_stop.clone(),
          Rc::clone(&inflight),
          Rc::clone(&sem),
        );
        let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
          let _guard = InflightTakeoverGuard { sid, set: t_set };
          let Either::Right(Ok(permit)) = select(t_stop.wait(), t_sem.acquire(1)).await else {
            return;
          };
          let _permit = OwnedSemPermit::from_permit(&t_sem, permit);
          for _ in 0..24_u8 {
            if t_stop.hit() {
              break;
            }
            let Ok(Some((cur_owner, None))) = t_mesh.topo.shard_owner(ShardId::new(sid)).await
            else {
              break;
            };
            if cur_owner != spi_node || t_mesh.lookup_shard_owner(sid).await.is_some() {
              break;
            }
            let (rtx, rrx) = mpmc::one_async();
            if !matches!(
              select(
                t_stop.wait(),
                ctrl_tx.send(CoreLeaseCmd::Acquire {
                  shard_id: sid,
                  reply: rtx
                })
              )
              .await,
              Either::Right(Ok(()))
            ) {
              break;
            }
            match select(t_stop.wait(), rrx.recv()).await {
              Either::Right(Ok(Ok(_))) => break,
              Either::Right(Ok(Err(err))) if err.is_retryable() => {
                if matches!(
                  select(t_stop.wait(), sleep(Duration::from_millis(250))).await,
                  Either::Left(())
                ) {
                  break;
                }
              }
              _ => break,
            }
          }
        });
      }
    }
    sem.close();
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn orphan takeover watcher: {err}")))
}

pub fn spawn_lease_renew_loop<L: LeaseSpi + 'static>(
  args: LeaseRenewArgs<L>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let LeaseRenewArgs {
    core_idx,
    spi_node,
    mesh,
    mgr,
    mut grant_li,
    mut lease_client,
    renew_seed_li,
  } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let orphan_h = if core_idx == 0 {
    Some(spawn_orphan_takeover_watcher(spi_node, mesh.clone(), stop)?)
  } else {
    None
  };
  let (renew_stop, renew_mesh) = (stop.clone(), mesh);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let (renew_step, mut seed_cache) = (
      Duration::from_millis((DEFAULT_LEASE_TTL_MS / 3).max(200)),
      SeedConnCache::new(),
    );
    let mut next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + renew_step);
    let (exp_tx, exp_rx) = mpmc::bounded_async::<(u64, u64)>(256);
    let exp_h = if !renew_seed_li.is_empty() {
      let (e_stop, e_mesh, e_seeds) = (
        renew_stop.clone(),
        renew_mesh.clone(),
        renew_seed_li.clone(),
      );
      Some(
        try_spawn_local_in(BACKGROUND_GROUP, async move {
          let mut cache = SeedConnCache::new();
          while let Either::Right(Ok((sid, ep))) = select(e_stop.wait(), exp_rx.recv()).await {
            let _ = select(
              e_stop.wait(),
              sync_grant_topo(
                &mut cache,
                &e_seeds,
                core_idx,
                &e_mesh.topo,
                (sid, spi_node.0, ep),
                true,
              ),
            )
            .await;
          }
          cache.clear();
          Ok::<(), Error>(())
        })
        .map_err(|err| Error::Server(format!("failed to spawn expired shard topo sync: {err}")))?,
      )
    } else {
      None
    };
    loop {
      let do_renew = if next_renew_at.is_some_and(|dl| Instant::now() >= dl) {
        true
      } else {
        match wait_ctrl_or_deadline(&renew_stop, &ctrl_rx, next_renew_at).await {
          Either::Left(()) | Either::Right(Either::Left(Err(_))) => break,
          Either::Right(Either::Left(Ok(cmd))) => {
            let mut ctx = LeaseCtrlCtx {
              core_idx,
              spi_node,
              mesh: &renew_mesh,
              mgr: &mgr,
              active_grant_li: &mut grant_li,
              lease_client: &mut lease_client,
              renew_seed_li: &renew_seed_li,
              seed_cache: &mut seed_cache,
              next_renew_at: &mut next_renew_at,
              renew_step,
            };
            exec_lease_ctrl_cmd(&mut ctx, cmd).await;
            false
          }
          Either::Right(Either::Right(())) => true,
        }
      };
      if do_renew {
        let (mut had_transient_err, key_li): (bool, Vec<u64>) =
          (false, grant_li.keys().copied().collect());
        for sid in key_li {
          if let Ok(cmd) = ctrl_rx.try_recv() {
            let mut ctx = LeaseCtrlCtx {
              core_idx,
              spi_node,
              mesh: &renew_mesh,
              mgr: &mgr,
              active_grant_li: &mut grant_li,
              lease_client: &mut lease_client,
              renew_seed_li: &renew_seed_li,
              seed_cache: &mut seed_cache,
              next_renew_at: &mut next_renew_at,
              renew_step,
            };
            exec_lease_ctrl_cmd(&mut ctx, cmd).await;
          }
          if renew_stop.hit() {
            break;
          }
          let Some(cur) = grant_li.get(&sid).copied() else {
            continue;
          };
          let Either::Right(renew_res) = select(renew_stop.wait(), lease_client.renew(cur)).await
          else {
            break;
          };
          match renew_res {
            Ok(next) => {
              if renew_seed_li.is_empty() {
                renew_mesh
                  .topo
                  .upsert_shard_grant(next.shard, next.owner, next.epoch)
                  .await;
              }
              grant_li.insert(sid, next);
            }
            Err(ref err) if is_terminal_lease_err(err) => {
              grant_li.remove(&sid);
              mgr.remove_held_if_revoked(ShardId::new(sid), cur.epoch);
              renew_mesh.remove_shard_owner(sid).await;
              renew_mesh
                .topo
                .remove_shard_grant(ShardId::new(sid), spi_node)
                .await;
              if !renew_seed_li.is_empty() {
                let _ = exp_tx.try_send((sid, cur.epoch.0));
              }
            }
            Err(DriverErr::NoQuorum | DriverErr::NotLeader { .. }) => {
              had_transient_err = true;
              break;
            }
            Err(_) => {}
          }
        }
        if renew_stop.hit() {
          break;
        }
        let next_step = if had_transient_err {
          renew_step.min(Duration::from_millis(250))
        } else {
          renew_step
        };
        next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + next_step);
      }
    }
    seed_cache.clear();
    if let Some(h) = exp_h {
      let _ = h.await;
    }
    if let Some(h) = orphan_h {
      let _ = h.await;
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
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
            let _ = tx
              .send(CoreLeaseCmd::Drain {
                shard_id,
                expected_owner,
                expected_epoch,
                reply,
              })
              .await;
          } else {
            let _ = reply.try_send(Err(Error::Invalid(format!(
              "shard {shard_id} not held on this node"
            ))));
          }
        }
        Either::Right(Ok(NodeShardCtrlCmd::Acquire { shard_id, reply })) => {
          let c = usize::try_from(shard_id).unwrap_or(0) % sc_mesh.total_cores;
          if let Some(tx) = sc_mesh.ctrl_tx_li.get(c).cloned() {
            let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
              let (acq_tx, acq_rx) = mpmc::one_async();
              let res = if tx
                .send(CoreLeaseCmd::Acquire {
                  shard_id,
                  reply: acq_tx,
                })
                .await
                .is_ok()
              {
                match acq_rx.recv().await {
                  Ok(Ok(ep)) => Ok(ep),
                  Ok(Err(err)) => Err(Error::Server(err.to_string())),
                  Err(_) => Err(Error::Server(String::from("shard acquire reply dropped"))),
                }
              } else {
                Err(Error::Server(String::from("shard acquire loop closed")))
              };
              let _ = reply.try_send(res);
            });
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
