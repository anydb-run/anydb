//! Shard orphan takeover watcher, shard control router, and peer KV RPC server.

use core::{cell::RefCell, pin::pin, time::Duration};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_kv_rpc::KvRpcHandler;
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{NodeId, ShardId};
use hio::{Either, current_net_core, select, time::sleep, try_spawn_local_in};
use hio_chan::mpmc;
use hio_quic_plain::PlainEndpoint;
use hio_rpc::RpcServer;
use hio_sync::Semaphore;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  super::{
    bootstrap::ListenerHandle,
    node::plain_cfg,
    node_kv::{AcquireErr, CoreLeaseCmd, KvNodeMesh, kv_service_peer_addr},
    node_topo::{NodePeerRpcHandler, NodeShardCtrlCmd},
    sched::BACKGROUND_GROUP,
  },
  dispatch::NodeCoreKvDispatch,
  mailbox::OwnedSemPermit,
};
use crate::error::{Error, Result};

struct InflightTakeoverGuard {
  sid: u64,
  set: Rc<RefCell<HashSet<u64>>>,
}

impl Drop for InflightTakeoverGuard {
  fn drop(&mut self) {
    self.set.borrow_mut().remove(&self.sid);
  }
}

pub(super) fn spawn_orphan_takeover_watcher(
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
          let deadline = Instant::now() + Duration::from_secs(24);
          while Instant::now() < deadline && !t_stop.hit() {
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
              Either::Right(Ok(Err(err)))
                if err.is_retryable_when_owner(true)
                  || matches!(err, AcquireErr::HeldByPeer { .. }) =>
              {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero()
                  || matches!(
                    select(t_stop.wait(), sleep(Duration::from_millis(500).min(rem))).await,
                    Either::Left(())
                  )
                {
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
