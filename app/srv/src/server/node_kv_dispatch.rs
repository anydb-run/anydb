//! Thread-local KV dispatcher forwarding remote-core shards through bounded `hio` channels (`IF87`).

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use {
  core::{result::Result as CoreResult, time::Duration},
  std::{collections::BTreeMap, net::SocketAddr, rc::Rc},
  anydb_cluster_topo::NodeRoleMask,
  anydb_kv_rpc::{
    KvLocalStore, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq,
    KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
    KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp,
    KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore,
  },
  anydb_kv_shard::ShardLeaseClient,
  anydb_net::Shutdown,
  anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi},
  anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId},
  hio::{Either, PlatDriver, current_net_core, select, time::sleep, try_spawn_local_in},
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc},
  hio_quic_plain::PlainEndpoint,
  hio_rpc::RpcServer,
  hlc_clock::HlcTs,
  super::{
    bootstrap::ListenerHandle,
    node::{plain_cfg, service_peer_addr},
    node_kv::{CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh},
    node_topo::{
      NodePeerRpcHandler, NodeShardCtrlCmd, TopoAnnounceReq, WireShardGrant, announce_to_seeds,
    },
    obj_adapter::NodeObjStore,
    sched::BACKGROUND_GROUP,
  },
  crate::error::{Error, Result},
};

#[cfg(feature = "role-kv")]
type CoreKvRes<T> = CoreResult<T, KvRpcErr>;
#[cfg(feature = "role-kv")]
type KvReply<T> = MAsyncTx<mpmc::One<CoreKvRes<T>>>;

#[cfg(feature = "role-kv")]
pub(super) enum KvMeshCmd {
  RegisterShard { shard_id: u64, core_idx: usize },
  RemoveShard { shard_id: u64 },
  LookupShard { shard_id: u64, reply: MAsyncTx<mpmc::One<Option<usize>>> },
  MarkCoreReady,
  WaitAllReady { reply: MAsyncTx<mpmc::One<()>> },
}

#[cfg(feature = "role-kv")]
pub(super) fn spawn_kv_mesh_actor(
  total_cores: usize,
  rx: MAsyncRx<mpmc::Ring<KvMeshCmd>>,
  stopped_tx: Option<CloseHandle<mpmc::Null>>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let actor_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _stop_guard = stopped_tx;
    let mut shard_cores: BTreeMap<u64, usize> = BTreeMap::new();
    let mut ready_cores = 0_usize;
    let mut waiters: Vec<MAsyncTx<mpmc::One<()>>> = Vec::new();
    loop {
      match select(actor_stop.wait(), rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => match cmd {
          KvMeshCmd::RegisterShard { shard_id, core_idx } => {
            shard_cores.insert(shard_id, core_idx);
          }
          KvMeshCmd::RemoveShard { shard_id } => {
            shard_cores.remove(&shard_id);
          }
          KvMeshCmd::LookupShard { shard_id, reply } => {
            let _ = reply.try_send(shard_cores.get(&shard_id).copied());
          }
          KvMeshCmd::MarkCoreReady => {
            ready_cores = ready_cores.saturating_add(1);
            if ready_cores >= total_cores {
              for w in waiters.drain(..) {
                let _ = w.try_send(());
              }
            }
          }
          KvMeshCmd::WaitAllReady { reply } => {
            if ready_cores >= total_cores {
              let _ = reply.try_send(());
            } else {
              waiters.push(reply);
            }
          }
        },
      }
    }
    drop(_stop_guard);
    while let Ok(cmd) = rx.try_recv() {
      drop(cmd);
    }
    waiters.clear();
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv mesh actor: {err}")))
}

/// Bounded per-core KV operation forwarded from core 0 RPC or sibling SQL cores (`IF87`).
#[cfg(feature = "role-kv")]
pub enum CoreKvCmd {
  Get { shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, reply: KvReply<Option<Vec<u8>>> },
  Put { shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, val: Vec<u8>, reply: KvReply<()> },
  Delete { shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, reply: KvReply<()> },
  Scan { shard: ShardId, epoch: Option<Epoch>, req: KvScanReq, reply: KvReply<Vec<KvScanItem>> },
  TxnGet { shard: ShardId, epoch: Option<Epoch>, req: KvTxnGetReq, reply: KvReply<KvTxnGetResp> },
  TxnScan { shard: ShardId, epoch: Option<Epoch>, req: KvTxnScanReq, reply: KvReply<KvTxnScanResp> },
  TxnPrepare { shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq, reply: KvReply<KvTxnPrepareResp> },
  TxnSingleCommit { shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq, commit_ts: HlcTs, reply: KvReply<KvTxnCommitResp> },
  TxnCommit { shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq, reply: KvReply<KvTxnCommitResp> },
  TxnAbort { shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq, reply: KvReply<()> },
  TxnStatus { shard: ShardId, epoch: Option<Epoch>, req: KvTxnStatusReq, reply: KvReply<KvTxnStatusResp> },
  TxnUnlock { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq, reply: KvReply<()> },
  TxnDeleteRange { shard: ShardId, epoch: Option<Epoch>, req: KvTxnDeleteRangeReq, reply: KvReply<KvTxnDeleteRangeResp> },
  TxnLock { shard: ShardId, epoch: Option<Epoch>, req: KvTxnLockReq, deadline: Option<DeadlineMs>, reply: KvReply<KvTxnLockResp> },
  TxnUnlockPess { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq, reply: KvReply<()> },
}

/// Thread-local KV dispatcher routing local shards directly and sibling-core shards via bounded `hio` mailboxes (`IF87`).
#[cfg(feature = "role-kv")]
#[derive(Clone)]
pub struct NodeCoreKvDispatch {
  pub(super) local_core: usize,
  pub(super) total_cores: usize,
  pub(super) lazy_shard_owner: Option<(usize, usize)>,
  pub(super) local_store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  pub(super) mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  pub(super) mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  pub(super) kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub(super) ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
}

#[cfg(feature = "role-kv")]
async fn send_stop_aware<T: Send>(
  tx: &MAsyncTx<mpmc::Ring<T>>,
  msg: T,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> bool {
  matches!(select(stopped_rx.recv(), tx.send(msg)).await, Either::Right(Ok(())))
}

#[cfg(feature = "role-kv")]
async fn recv_stop_aware<T: Send>(
  rx: MAsyncRx<mpmc::One<T>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await {
    Either::Left(_) => None,
    Either::Right(res) => res.ok(),
  }
}

#[cfg(feature = "role-kv")]
impl NodeCoreKvDispatch {
  async fn target_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    let (reply_tx, reply_rx) = mpmc::one_async();
    if !send_stop_aware(
      &self.mesh_tx,
      KvMeshCmd::LookupShard { shard_id: shard.0, reply: reply_tx },
      &self.mesh_stopped_rx,
    )
    .await
    {
      return Err(KvRpcErr::NotHeld(shard));
    }
    if let Some(Some(core)) = recv_stop_aware(reply_rx, &self.mesh_stopped_rx).await {
      return Ok(core);
    }
    if let Some((rank, node_cnt)) = self.lazy_shard_owner
      && ((usize::try_from(shard.0).unwrap_or(0) % node_cnt.max(1)) == rank)
    {
      let owner_core = usize::try_from(shard.0).unwrap_or(0) % self.total_cores.max(1);
      let Some(ctrl_tx) = self.ctrl_tx_li.get(owner_core) else {
        return Err(KvRpcErr::NotHeld(shard));
      };
      let (acq_tx, acq_rx) = mpmc::one_async();
      if !send_stop_aware(
        ctrl_tx,
        CoreLeaseCmd::Acquire { shard_id: shard.0, reply: acq_tx },
        &self.mesh_stopped_rx,
      )
      .await
      {
        return Err(KvRpcErr::NotHeld(shard));
      }
      if matches!(recv_stop_aware(acq_rx, &self.mesh_stopped_rx).await, Some(Ok(_))) {
        return Ok(owner_core);
      }
    }
    Err(KvRpcErr::NotHeld(shard))
  }

  async fn forward<R: Send>(
    &self,
    core: usize,
    shard: ShardId,
    make: impl FnOnce(KvReply<R>) -> CoreKvCmd,
  ) -> CoreKvRes<R> {
    let Some(tx) = self.kv_tx_li.get(core) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    let (rtx, rrx) = mpmc::one_async();
    if !send_stop_aware(tx, make(rtx), &self.mesh_stopped_rx).await {
      return Err(KvRpcErr::NotHeld(shard));
    }
    recv_stop_aware(rrx, &self.mesh_stopped_rx)
      .await
      .ok_or(KvRpcErr::NotHeld(shard))?
  }
}

#[cfg(feature = "role-kv")]
impl KvLocalStore for NodeCoreKvDispatch {
  async fn get(&self, shard: ShardId, epoch: Option<Epoch>, key: &[u8]) -> CoreKvRes<Option<Vec<u8>>> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.get(shard, epoch, key).await;
    }
    let k = key.to_vec();
    self.forward(core, shard, |reply| CoreKvCmd::Get { shard, epoch, key: k, reply }).await
  }

  async fn put(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, val: Vec<u8>) -> CoreKvRes<()> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.put(shard, epoch, key, val).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::Put { shard, epoch, key, val, reply }).await
  }

  async fn delete(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>) -> CoreKvRes<()> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.delete(shard, epoch, key).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::Delete { shard, epoch, key, reply }).await
  }

  async fn scan(&self, shard: ShardId, epoch: Option<Epoch>, req: &KvScanReq) -> CoreKvRes<Vec<KvScanItem>> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.scan(shard, epoch, req).await;
    }
    let req = req.clone();
    self.forward(core, shard, |reply| CoreKvCmd::Scan { shard, epoch, req, reply }).await
  }

  async fn txn_prepare(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq) -> CoreKvRes<KvTxnPrepareResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_prepare(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnPrepare { shard, epoch, req, reply }).await
  }

  async fn txn_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq) -> CoreKvRes<KvTxnCommitResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_commit(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnCommit { shard, epoch, req, reply }).await
  }

  async fn txn_abort(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq) -> CoreKvRes<()> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_abort(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnAbort { shard, epoch, req, reply }).await
  }

  async fn txn_status(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnStatusReq) -> CoreKvRes<KvTxnStatusResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_status(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnStatus { shard, epoch, req, reply }).await
  }

  async fn txn_unlock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq) -> CoreKvRes<()> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_unlock(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnUnlock { shard, epoch, req, reply }).await
  }

  async fn txn_get(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnGetReq) -> CoreKvRes<KvTxnGetResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_get(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnGet { shard, epoch, req, reply }).await
  }

  async fn txn_single_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq, commit_ts: HlcTs) -> CoreKvRes<KvTxnCommitResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_single_commit(shard, epoch, req, commit_ts).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnSingleCommit { shard, epoch, req, commit_ts, reply }).await
  }

  async fn txn_scan(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnScanReq) -> CoreKvRes<KvTxnScanResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_scan(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnScan { shard, epoch, req, reply }).await
  }

  async fn txn_lock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnLockReq, deadline: Option<DeadlineMs>) -> CoreKvRes<KvTxnLockResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_lock(shard, epoch, req, deadline).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnLock { shard, epoch, req, deadline, reply }).await
  }

  async fn txn_unlock_pess(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq) -> CoreKvRes<()> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_unlock_pess(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnUnlockPess { shard, epoch, req, reply }).await
  }

  async fn txn_delete_range(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnDeleteRangeReq) -> CoreKvRes<KvTxnDeleteRangeResp> {
    let core = self.target_core(shard).await?;
    if core == self.local_core {
      return self.local_store.txn_delete_range(shard, epoch, req).await;
    }
    self.forward(core, shard, |reply| CoreKvCmd::TxnDeleteRange { shard, epoch, req, reply }).await
  }
}

#[cfg(feature = "role-kv")]
pub(super) async fn serve_core_kv_cmd(
  store: &ShardKvStore<NodeObjStore, PlatDriver>,
  cmd: CoreKvCmd,
) {
  match cmd {
    CoreKvCmd::Get { shard, epoch, key, reply } => { let _ = reply.try_send(store.get(shard, epoch, &key).await); }
    CoreKvCmd::Put { shard, epoch, key, val, reply } => { let _ = reply.try_send(store.put(shard, epoch, key, val).await); }
    CoreKvCmd::Delete { shard, epoch, key, reply } => { let _ = reply.try_send(store.delete(shard, epoch, key).await); }
    CoreKvCmd::Scan { shard, epoch, req, reply } => { let _ = reply.try_send(store.scan(shard, epoch, &req).await); }
    CoreKvCmd::TxnGet { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_get(shard, epoch, req).await); }
    CoreKvCmd::TxnScan { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_scan(shard, epoch, req).await); }
    CoreKvCmd::TxnPrepare { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_prepare(shard, epoch, req).await); }
    CoreKvCmd::TxnSingleCommit { shard, epoch, req, commit_ts, reply } => {
      let _ = reply.try_send(store.txn_single_commit(shard, epoch, req, commit_ts).await);
    }
    CoreKvCmd::TxnCommit { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_commit(shard, epoch, req).await); }
    CoreKvCmd::TxnAbort { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_abort(shard, epoch, req).await); }
    CoreKvCmd::TxnStatus { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_status(shard, epoch, req).await); }
    CoreKvCmd::TxnUnlock { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_unlock(shard, epoch, req).await); }
    CoreKvCmd::TxnDeleteRange { shard, epoch, req, reply } => {
      let _ = reply.try_send(store.txn_delete_range(shard, epoch, req).await);
    }
    CoreKvCmd::TxnLock { shard, epoch, req, deadline, reply } => {
      let _ = reply.try_send(store.txn_lock(shard, epoch, req, deadline).await);
    }
    CoreKvCmd::TxnUnlockPess { shard, epoch, req, reply } => {
      let _ = reply.try_send(store.txn_unlock_pess(shard, epoch, req).await);
    }
  }
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub(super) struct LeaseRenewArgs<W> {
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) mesh: KvNodeMesh,
  pub(super) grants: BTreeMap<u64, LeaseGrant>,
  pub(super) lease_client: ShardLeaseClient<
    NodeObjStore,
    PlatDriver,
    anydb_cache_hybrid::HybridCache<NodeObjStore, PlatDriver>,
    W,
  >,
  pub(super) renew_seeds: Vec<SocketAddr>,
  pub(super) renew_peer_listen: Option<SocketAddr>,
}

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub(super) fn spawn_lease_renew_loop<W>(args: LeaseRenewArgs<W>, stop: &Shutdown) -> Result<ListenerHandle>
where
  W: anydb_spi_cluster::ConsensusDriver + 'static,
{
  let LeaseRenewArgs {
    core_idx,
    spi_node,
    mesh,
    grants,
    mut lease_client,
    renew_seeds,
    renew_peer_listen,
  } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let renew_stop = stop.clone();
  let renew_mesh = mesh;
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut active_grants = grants;
    let renew_step = Duration::from_millis((DEFAULT_LEASE_TTL_MS / 3).max(200));
    loop {
      match select(renew_stop.wait(), select(ctrl_rx.recv(), sleep(renew_step))).await {
        Either::Left(()) => break,
        Either::Right(Either::Left(Ok(CoreLeaseCmd::Drain { shard_id, reply }))) => {
          let sid = ShardId::new(shard_id);
          let res = match active_grants.get(&shard_id).copied() {
            Some(grant) => match lease_client.revoke(grant).await {
              Ok(()) | Err(DriverErr::LeaseExpired | DriverErr::Fenced) => {
                active_grants.remove(&shard_id);
                renew_mesh.remove_shard_owner(shard_id).await;
                renew_mesh.topo.remove_shard_grant(sid, spi_node).await;
                Ok(grant.epoch.0)
              }
              Err(err) => Err(Error::Server(format!("shard `{shard_id}` revoke failed: {err}"))),
            },
            None => Err(Error::Invalid(format!("shard {shard_id} not held on core {core_idx}"))),
          };
          let _ = reply.try_send(res);
        }
        Either::Right(Either::Left(Ok(CoreLeaseCmd::Acquire { shard_id, reply }))) => {
          let sid = ShardId::new(shard_id);
          let res = if let Some(cur) = active_grants.get(&shard_id) {
            Ok(cur.epoch.0)
          } else {
            match lease_client.acquire(sid).await {
              Ok(grant) => {
                renew_mesh.register_shard_owner(shard_id, core_idx).await;
                renew_mesh.topo.upsert_shard_grant(grant.shard, grant.owner, grant.epoch).await;
                let ep = grant.epoch.0;
                active_grants.insert(shard_id, grant);
                if !renew_seeds.is_empty()
                  && let Some(pb) = renew_peer_listen
                {
                  let req = TopoAnnounceReq {
                    node_id: spi_node.0,
                    incarnation: renew_mesh.incarnation,
                    addr: service_peer_addr(pb, 0).to_string(),
                    role_bits: NodeRoleMask::DATA.raw(),
                    shard_li: vec![WireShardGrant { shard_id, owner: grant.owner.0, epoch: ep }],
                  };
                  let _ = announce_to_seeds(&renew_seeds, core_idx, &req).await;
                }
                Ok(ep)
              }
              Err(err) => Err(Error::Server(format!("shard `{shard_id}` acquire failed: {err}"))),
            }
          };
          let _ = reply.try_send(res);
        }
        Either::Right(Either::Left(Err(_))) => break,
        Either::Right(Either::Right(())) => {
          let keys: Vec<u64> = active_grants.keys().copied().collect();
          for sid in keys {
            let Some(cur) = active_grants.get(&sid).copied() else { continue };
            match lease_client.renew(cur).await {
              Ok(next) => {
                renew_mesh.topo.upsert_shard_grant(next.shard, next.owner, next.epoch).await;
                active_grants.insert(sid, next);
              }
              Err(DriverErr::Fenced | DriverErr::StaleEpoch { .. } | DriverErr::NotLeader { .. }) => {
                active_grants.remove(&sid);
                renew_mesh.remove_shard_owner(sid).await;
                renew_mesh.topo.remove_shard_grant(ShardId::new(sid), spi_node).await;
              }
              Err(_) => {}
            }
          }
        }
      }
    }
    while let Ok(cmd) = ctrl_rx.try_recv() {
      drop(cmd);
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}

#[cfg(feature = "role-kv")]
pub(super) fn spawn_shard_ctrl_router(mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let sc_rx = mesh.shard_ctrl_rx.clone();
  let sc_mesh = mesh.clone();
  let sc_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(sc_stop.wait(), sc_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(NodeShardCtrlCmd::Drain { shard_id, reply })) => {
          if let Some(c) = sc_mesh.lookup_shard_owner(shard_id).await
            && let Some(tx) = sc_mesh.ctrl_tx_li.get(c)
          {
            let _ = tx.send(CoreLeaseCmd::Drain { shard_id, reply }).await;
          } else {
            let _ = reply.try_send(Err(Error::Invalid(format!("shard {shard_id} not held on this node"))));
          }
        }
        Either::Right(Ok(NodeShardCtrlCmd::Acquire { shard_id, reply })) => {
          let c = usize::try_from(shard_id).unwrap_or(0) % sc_mesh.total_cores;
          if let Some(tx) = sc_mesh.ctrl_tx_li.get(c) {
            let _ = tx.send(CoreLeaseCmd::Acquire { shard_id, reply }).await;
          } else {
            let _ = reply.try_send(Err(Error::Server(String::from("no core available for shard acquire"))));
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

#[cfg(feature = "role-kv")]
pub(super) fn spawn_kv_rpc_server(
  core_idx: usize,
  peer_base: SocketAddr,
  dispatch: NodeCoreKvDispatch,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let kv_addr = service_peer_addr(peer_base, 0);
  let ep = PlainEndpoint::bind(current_net_core(), kv_addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("kv rpc bind `{kv_addr}` failed: {err}")))?;
  let handler = NodePeerRpcHandler::new(
    KvRpcHandler::new(dispatch),
    mesh.topo.clone(),
    Some(mesh.shard_ctrl_tx.clone()),
  );
  let srv = RpcServer::new(ep);
  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut serve = core::pin::pin!(srv.serve(handler));
    match select(task_stop.wait(), &mut serve).await {
      Either::Left(()) => {
        srv.begin_drain();
        serve.await.map_err(|err| Error::Server(format!("kv rpc serve failed: {err}")))?;
        let metrics = srv.metrics();
        if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
          let _ = hio_exec::timeout(Duration::from_secs(5), async {
            loop {
              let cur = srv.metrics();
              if cur.inflight_streams == 0 && cur.queued_streams == 0 {
                break;
              }
              sleep(Duration::from_millis(2)).await;
            }
          })
          .await;
          hio::yield_now().await;
        }
        Ok(())
      }
      Either::Right(Ok(())) => Ok(()),
      Either::Right(Err(err)) => Err(Error::Server(format!("kv rpc serve failed: {err}"))),
    }
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv rpc server: {err}")))
}
