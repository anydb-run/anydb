//! Thread-local KV dispatcher, bounded concurrent core mailbox, remote lease RPC authority, and lease renewal.

#[cfg(feature = "role-kv")]
use {
  core::{cell::{Cell, RefCell}, future::Future, pin::pin, result::Result as CoreResult, time::Duration},
  std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant},
  anydb_cache_hybrid::HybridCache,
  anydb_kv_rpc::{
    KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq,
    KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp,
    KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
    KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq,
    KvTxnUnlockReq, ShardKvStore,
  },
  anydb_kv_shard::{
    LeaseAuthority, ShardAuthView, ShardMgr,
    lease_rpc::{
      LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
      LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE,
      M_LEASE_VIEW, SVC_LEASE,
    },
  },
  anydb_net::Shutdown,
  anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi},
  anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId},
  hio::{Either, PlatDriver, current_net_core, select, time::{sleep, timeout}, try_spawn_local_in},
  hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, RecvErr, mpmc},
  hio_quic_plain::PlainEndpoint,
  hio_rpc::{CallOpts, RpcClient, RpcErr, RpcServer},
  hio_sync::{AbortSource, AbortToken, Notify, Semaphore},
  hlc_clock::HlcTs,
  ihash::{HashMap, HashMapExt, HashSet, HashSetExt},
  super::{
    bootstrap::ListenerHandle,
    node::{ephemeral_bind_for, plain_cfg},
    node_kv::{CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh, kv_service_peer_addr},
    node_topo::{NodePeerRpcHandler, NodeShardCtrlCmd, NodeTopoCoord, sync_shard_grant_to_seeds},
    obj_adapter::NodeObjStore,
    sched::BACKGROUND_GROUP,
  },
  crate::error::{Error, Result},
};
#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
use super::node_witness::{WitnessLeaseOp, WitnessRelayMesh};

#[cfg(feature = "role-kv")]
type CoreKvRes<T> = CoreResult<T, KvRpcErr>;
#[cfg(feature = "role-kv")]
type KvReply<T> = MAsyncTx<mpmc::One<CoreKvRes<T>>>;

#[cfg(feature = "role-kv")]
const MAILBOX_GENERAL_CONCURRENCY: usize = 64;
#[cfg(feature = "role-kv")]
const MAILBOX_LOCK_CONCURRENCY: usize = 4096;
#[cfg(feature = "role-kv")]
const MAILBOX_UNBOUNDED_LOCK_CONCURRENCY: usize = 2048;
#[cfg(feature = "role-kv")]
const MAILBOX_REL_CONCURRENCY: usize = 128;
#[cfg(feature = "role-kv")]
const LEASE_RPC_TIMEOUT: Duration = Duration::from_millis(1_200);

#[cfg(feature = "role-kv")]
pub(super) struct RpcWitnessLeaseAuthority {
  core_idx: usize,
  peer_li: Vec<SocketAddr>,
  v4_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  v6_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  conn_li: RefCell<Vec<Option<RpcClient<PlatDriver>>>>,
  active_idx: Cell<usize>,
}

#[cfg(feature = "role-kv")]
impl RpcWitnessLeaseAuthority {
  pub(super) fn new(core_idx: usize, peer_li: Vec<SocketAddr>) -> Self {
    let cnt = peer_li.len();
    Self { core_idx, peer_li, v4_ep: RefCell::new(None), v6_ep: RefCell::new(None), conn_li: RefCell::new(vec![None; cnt]), active_idx: Cell::new(0) }
  }

  fn drop_conn(&self, idx: usize) {
    if let Some(slot) = self.conn_li.borrow_mut().get_mut(idx) { *slot = None; }
  }

  async fn get_client(&self, idx: usize) -> CoreResult<RpcClient<PlatDriver>, ()> {
    let cached = self.conn_li.borrow().get(idx).and_then(Clone::clone);
    if let Some(cli) = cached {
      if !cli.is_peer_draining() { return Ok(cli); }
      self.drop_conn(idx);
    }
    let addr = self.peer_li[idx];
    let ep = {
      let (mut v4, mut v6) = (self.v4_ep.borrow_mut(), self.v6_ep.borrow_mut());
      let slot = if addr.is_ipv6() { &mut *v6 } else { &mut *v4 };
      if let Some(e) = slot { Rc::clone(e) } else {
        let e = PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(addr), plain_cfg(self.core_idx)).map(Rc::new).map_err(|_| ())?;
        *slot = Some(Rc::clone(&e));
        e
      }
    };
    let Ok(Ok(conn)) = timeout(LEASE_RPC_TIMEOUT, ep.connect(addr)).await else { return Err(()); };
    let cli = RpcClient::new(conn);
    if let Some(slot) = self.conn_li.borrow_mut().get_mut(idx) { *slot = Some(cli.clone()); }
    Ok(cli)
  }

  async fn call_peer<Req: icode::Encode>(&self, method_id: u32, req: &Req, failover_on_sent_err: bool) -> DriverResult<LeaseRpcResp> {
    let len = self.peer_li.len();
    if len == 0 { return Err(DriverErr::NoQuorum); }
    let start = self.active_idx.get();
    let mut last_err = None;
    for off in 0..len {
      let cur = (start + off) % len;
      let Ok(cli) = self.get_client(cur).await else {
        self.active_idx.set((cur + 1) % len);
        last_err.get_or_insert(DriverErr::NoQuorum);
        continue;
      };
      match timeout(
        LEASE_RPC_TIMEOUT,
        cli.unary_with_opts::<Req, LeaseRpcResp>(SVC_LEASE, method_id, req, CallOpts::default().with_timeout(LEASE_RPC_TIMEOUT)),
      ).await {
        Ok(Ok(LeaseRpcResp::Err(err))) => {
          let derr = DriverErr::from(err);
          if matches!(derr, DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }) {
            self.active_idx.set((cur + 1) % len);
            if failover_on_sent_err {
              last_err = Some(derr);
              continue;
            }
          }
          return Err(derr);
        }
        Ok(Ok(resp)) => { self.active_idx.set(cur); return Ok(resp); }
        Err(_) | Ok(Err(RpcErr::Timeout | RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Canceled)) => {
          self.drop_conn(cur);
          self.active_idx.set((cur + 1) % len);
          if failover_on_sent_err {
            last_err.get_or_insert(DriverErr::NoQuorum);
            continue;
          }
          return Err(last_err.unwrap_or(DriverErr::NoQuorum));
        }
        Ok(Err(err)) => { self.drop_conn(cur); return Err(DriverErr::Internal(err.to_string().into())); }
      }
    }
    Err(last_err.unwrap_or(DriverErr::NoQuorum))
  }
}

#[cfg(feature = "role-kv")]
pub(super) enum NodeLeaseAuthority {
  #[cfg(feature = "role-consensus")]
  Local(WitnessRelayMesh),
  Rpc(RpcWitnessLeaseAuthority),
}

#[cfg(feature = "role-kv")]
impl NodeLeaseAuthority {
  async fn dispatch_grant<Req: icode::Encode>(
    &self, shard: ShardId, method: u32, req: &Req, failover_sent: bool,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseGrant> {
    let resp = match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay) => relay.call_lease(local_op).await,
      Self::Rpc(rpc) => rpc.call_peer(method, req, failover_sent).await?,
    };
    match resp {
      LeaseRpcResp::Grant { owner, epoch, .. } => Ok(LeaseGrant { shard, owner: NodeId(owner), epoch: Epoch(epoch), expire_ms: DeadlineMs(0) }),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease grant rpc response".into())),
    }
  }
}

#[cfg(feature = "role-kv")]
impl LeaseAuthority for NodeLeaseAuthority {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let req = LeaseBeginHandoffReq { shard: shard.0, owner: owner.0 };
    self.dispatch_grant(shard, M_LEASE_BEGIN_HANDOFF, &req, true, #[cfg(feature = "role-consensus")] WitnessLeaseOp::BeginHandoff { shard: shard.0, owner: owner.0 }).await
  }
  async fn publish(&mut self, shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> DriverResult<LeaseGrant> {
    let req = LeasePublishReq { shard: shard.0, owner: owner.0, epoch: epoch.0, ttl_ms };
    self.dispatch_grant(shard, M_LEASE_PUBLISH, &req, true, #[cfg(feature = "role-consensus")] WitnessLeaseOp::Publish { shard: shard.0, owner: owner.0, epoch: epoch.0, ttl_ms }).await
  }
  async fn renew(&mut self, shard: ShardId, owner: NodeId, epoch: Epoch, prev_gen: u64, ttl_ms: u64) -> DriverResult<LeaseGrant> {
    let req = LeaseRenewReq { shard: shard.0, owner: owner.0, epoch: epoch.0, prev_gen, ttl_ms };
    self.dispatch_grant(shard, M_LEASE_RENEW, &req, true, #[cfg(feature = "role-consensus")] WitnessLeaseOp::Renew { shard: shard.0, owner: owner.0, epoch: epoch.0, prev_gen, ttl_ms }).await
  }
  async fn revoke(&mut self, shard: ShardId, owner: NodeId, epoch: Epoch, seq: u64) -> DriverResult<()> {
    let req = LeaseRevokeReq { shard: shard.0, owner: owner.0, epoch: epoch.0, seq };
    let resp = match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay) => relay.call_lease(WitnessLeaseOp::Revoke { shard: shard.0, owner: owner.0, epoch: epoch.0, seq }).await,
      Self::Rpc(rpc) => rpc.call_peer(M_LEASE_REVOKE, &req, true).await?,
    };
    match resp {
      LeaseRpcResp::Unit => Ok(()),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease revoke rpc response".into())),
    }
  }
  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let req = LeaseViewReq { shard: shard.0, sync: true };
    let resp = match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay) => relay.call_lease(WitnessLeaseOp::View { shard: shard.0, sync: true }).await,
      Self::Rpc(rpc) => rpc.call_peer(M_LEASE_VIEW, &req, true).await?,
    };
    match resp {
      LeaseRpcResp::View(opt) => Ok(opt.map(|v| {
        let serviceable = v.owner.map(|o| LeaseGrant { shard, owner: NodeId(o), epoch: Epoch(v.epoch), expire_ms: DeadlineMs(v.ttl_ms) });
        (ShardAuthView { fenced_epoch: Epoch(v.fenced_epoch), serviceable }, v.seq)
      })),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease view rpc response".into())),
    }
  }
}

#[cfg(feature = "role-kv")]
pub(super) enum KvMeshCmd {
  RegisterShard { shard_id: u64, core_idx: usize },
  RemoveShard { shard_id: u64 },
  MarkDrained { shard_id: u64 },
  IsDrained { shard_id: u64, reply: MAsyncTx<mpmc::One<bool>> },
  LookupShard { shard_id: u64, reply: MAsyncTx<mpmc::One<Option<usize>>> },
  LookupCount { reply: MAsyncTx<mpmc::One<u64>> },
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
    let mut shard_core_li: HashMap<u64, usize> = HashMap::new();
    let mut drained_shard_li: HashSet<u64> = HashSet::new();
    let mut ready_cores = 0_usize;
    let mut lookup_cnt = 0_u64;
    let mut waiter_li: Vec<MAsyncTx<mpmc::One<()>>> = Vec::new();
    loop {
      match select(actor_stop.wait(), rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => match cmd {
          KvMeshCmd::RegisterShard { shard_id, core_idx } => {
            drained_shard_li.remove(&shard_id);
            shard_core_li.insert(shard_id, core_idx);
          }
          KvMeshCmd::RemoveShard { shard_id } => { shard_core_li.remove(&shard_id); }
          KvMeshCmd::MarkDrained { shard_id } => {
            shard_core_li.remove(&shard_id);
            drained_shard_li.insert(shard_id);
          }
          KvMeshCmd::IsDrained { shard_id, reply } => { let _ = reply.try_send(drained_shard_li.contains(&shard_id)); }
          KvMeshCmd::LookupShard { shard_id, reply } => {
            lookup_cnt = lookup_cnt.saturating_add(1);
            let _ = reply.try_send(shard_core_li.get(&shard_id).copied());
          }
          KvMeshCmd::LookupCount { reply } => { let _ = reply.try_send(lookup_cnt); }
          KvMeshCmd::MarkCoreReady => {
            ready_cores = ready_cores.saturating_add(1);
            if ready_cores >= total_cores {
              for w in waiter_li.drain(..) { let _ = w.try_send(()); }
            }
          }
          KvMeshCmd::WaitAllReady { reply } => {
            if ready_cores >= total_cores { let _ = reply.try_send(()); } else { waiter_li.push(reply); }
          }
        },
      }
    }
    drop(_stop_guard);
    while let Ok(cmd) = rx.try_recv() { drop(cmd); }
    waiter_li.clear();
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv mesh actor: {err}")))
}

/// Bounded per-core general and lock-wait KV operations forwarded across cores (`IF87` + `IF148`).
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
  TxnStatus { shard: ShardId, epoch: Option<Epoch>, req: KvTxnStatusReq, reply: KvReply<KvTxnStatusResp> },
  TxnDeleteRange { shard: ShardId, epoch: Option<Epoch>, req: KvTxnDeleteRangeReq, reply: KvReply<KvTxnDeleteRangeResp> },
  TxnLock { shard: ShardId, epoch: Option<Epoch>, req: KvTxnLockReq, deadline: Option<DeadlineMs>, reply: KvReply<KvTxnLockResp> },
  PollCdc { shard: ShardId, epoch: Option<Epoch>, req: KvPollCdcReq, reply: KvReply<KvPollCdcResp> },
}

/// Dedicated release-class fast-lane commands isolated from blocking `TxnLock` queues (`IF148`).
#[cfg(feature = "role-kv")]
pub enum CoreRelCmd {
  Commit { shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq, reply: KvReply<KvTxnCommitResp> },
  Abort { shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq, reply: KvReply<()> },
  Unlock { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq, reply: KvReply<()> },
  UnlockPess { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq, reply: KvReply<()> },
}

#[cfg(feature = "role-kv")]
pub(super) type NodeShardMgr = Rc<ShardMgr<NodeObjStore, PlatDriver, HybridCache<NodeObjStore, PlatDriver>>>;

/// Thread-local KV dispatcher routing local shards directly and sibling-core shards via bounded mailboxes (`IF87` + `IF88`).
#[cfg(feature = "role-kv")]
#[derive(Clone)]
pub struct NodeCoreKvDispatch {
  pub(super) local_core: usize,
  pub(super) total_cores: usize,
  pub(super) self_node: NodeId,
  pub(super) mgr: NodeShardMgr,
  pub(super) local_store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  pub(super) topo: NodeTopoCoord,
  pub(super) mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>,
  pub(super) mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  pub(super) kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub(super) kv_lock_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub(super) kv_rel_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreRelCmd>>>,
  pub(super) ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
  pub(super) remote_core_cache: Rc<RefCell<HashMap<u64, usize>>>,
}

#[cfg(feature = "role-kv")]
async fn send_stop_aware<T: Send>(tx: &MAsyncTx<mpmc::Ring<T>>, msg: T, stopped_rx: &MAsyncRx<mpmc::Null>) -> bool {
  matches!(select(stopped_rx.recv(), tx.send(msg)).await, Either::Right(Ok(())))
}

#[cfg(feature = "role-kv")]
async fn recv_stop_aware<T: Send>(rx: MAsyncRx<mpmc::One<T>>, stopped_rx: &MAsyncRx<mpmc::Null>) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await { Either::Left(_) => None, Either::Right(res) => res.ok() }
}

#[cfg(feature = "role-kv")]
impl NodeCoreKvDispatch {
  async fn is_shard_drained(&self, shard: ShardId) -> bool {
    let (reply, rx) = mpmc::one_async();
    if !send_stop_aware(&self.mesh_tx, KvMeshCmd::IsDrained { shard_id: shard.0, reply }, &self.mesh_stopped_rx).await { return true; }
    recv_stop_aware(rx, &self.mesh_stopped_rx).await.unwrap_or(true)
  }

  async fn resolve_or_acquire_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1 {
      let (reply_tx, reply_rx) = mpmc::one_async();
      if !send_stop_aware(&self.mesh_tx, KvMeshCmd::LookupShard { shard_id: shard.0, reply: reply_tx }, &self.mesh_stopped_rx).await {
        return Err(KvRpcErr::NotHeld(shard));
      }
      if let Some(Some(core)) = recv_stop_aware(reply_rx, &self.mesh_stopped_rx).await {
        if core != self.local_core { self.remote_core_cache.borrow_mut().insert(shard.0, core); }
        return Ok(core);
      }
    }
    if self.is_shard_drained(shard).await { return Err(KvRpcErr::NotHeld(shard)); }
    // Only acquire on demand when authoritative topology assigns `shard` to `self_node` (IF146).
    let Some((owner, _)) = self.topo.shard_owner(shard).await.ok().flatten() else { return Err(KvRpcErr::NotHeld(shard)); };
    if owner != self.self_node { return Err(KvRpcErr::NotHeld(shard)); }
    let owner_core = usize::try_from(shard.0).unwrap_or(0) % self.total_cores.max(1);
    let Some(ctrl_tx) = self.ctrl_tx_li.get(owner_core) else { return Err(KvRpcErr::NotHeld(shard)); };
    let (acq_tx, acq_rx) = mpmc::one_async();
    if !send_stop_aware(ctrl_tx, CoreLeaseCmd::Acquire { shard_id: shard.0, reply: acq_tx }, &self.mesh_stopped_rx).await {
      return Err(KvRpcErr::NotHeld(shard));
    }
    if matches!(recv_stop_aware(acq_rx, &self.mesh_stopped_rx).await, Some(Ok(_))) {
      if owner_core != self.local_core { self.remote_core_cache.borrow_mut().insert(shard.0, owner_core); }
      return Ok(owner_core);
    }
    Err(KvRpcErr::NotHeld(shard))
  }

  async fn target_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1
      && let Some(cached) = self.remote_core_cache.borrow().get(&shard.0).copied()
      && cached != self.local_core
    {
      return Ok(cached);
    }
    self.resolve_or_acquire_core(shard).await
  }

  async fn forward_chan<C: Send, R: Send>(
    &self,
    tx_li: &[MAsyncTx<mpmc::Ring<C>>],
    core: usize,
    shard: ShardId,
    make: impl FnOnce(KvReply<R>) -> C,
  ) -> CoreKvRes<R> {
    let Some(tx) = tx_li.get(core) else {
      return Err(KvRpcErr::NotHeld(shard));
    };
    let (rtx, rrx) = mpmc::one_async();
    if !send_stop_aware(tx, make(rtx), &self.mesh_stopped_rx).await {
      return Err(KvRpcErr::NotHeld(shard));
    }
    let res = recv_stop_aware(rrx, &self.mesh_stopped_rx).await.ok_or(KvRpcErr::NotHeld(shard))?;
    if matches!(res, Err(KvRpcErr::NotHeld(_))) {
      self.remote_core_cache.borrow_mut().remove(&shard.0);
    }
    res
  }
}

#[cfg(feature = "role-kv")]
macro_rules! dispatch_kv_op {
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $make_cmd:expr) => {{
    if $self.mgr.lease($shard).is_some() {
      return $local_call.await;
    }
    let core = $self.target_core($shard).await?;
    if core == $self.local_core {
      return $local_call.await;
    }
    $self.forward_chan($tx_li, core, $shard, $make_cmd).await
  }};
}

#[cfg(feature = "role-kv")]
impl KvLocalStore for NodeCoreKvDispatch {
  async fn get(&self, shard: ShardId, epoch: Option<Epoch>, key: &[u8]) -> CoreKvRes<Option<Vec<u8>>> {
    dispatch_kv_op!(self, shard, self.local_store.get(shard, epoch, key), &self.kv_tx_li, |reply| CoreKvCmd::Get { shard, epoch, key: key.to_vec(), reply })
  }
  async fn put(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>, val: Vec<u8>) -> CoreKvRes<()> {
    dispatch_kv_op!(self, shard, self.local_store.put(shard, epoch, key.clone(), val.clone()), &self.kv_tx_li, |reply| CoreKvCmd::Put { shard, epoch, key, val, reply })
  }
  async fn delete(&self, shard: ShardId, epoch: Option<Epoch>, key: Vec<u8>) -> CoreKvRes<()> {
    dispatch_kv_op!(self, shard, self.local_store.delete(shard, epoch, key.clone()), &self.kv_tx_li, |reply| CoreKvCmd::Delete { shard, epoch, key, reply })
  }
  async fn scan(&self, shard: ShardId, epoch: Option<Epoch>, req: &KvScanReq) -> CoreKvRes<Vec<KvScanItem>> {
    dispatch_kv_op!(self, shard, self.local_store.scan(shard, epoch, req), &self.kv_tx_li, |reply| CoreKvCmd::Scan { shard, epoch, req: req.clone(), reply })
  }
  async fn txn_prepare(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq) -> CoreKvRes<KvTxnPrepareResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_prepare(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::TxnPrepare { shard, epoch, req, reply })
  }
  async fn txn_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq) -> CoreKvRes<KvTxnCommitResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_commit(shard, epoch, req.clone()), &self.kv_rel_tx_li, |reply| CoreRelCmd::Commit { shard, epoch, req, reply })
  }
  async fn txn_abort(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq) -> CoreKvRes<()> {
    dispatch_kv_op!(self, shard, self.local_store.txn_abort(shard, epoch, req.clone()), &self.kv_rel_tx_li, |reply| CoreRelCmd::Abort { shard, epoch, req, reply })
  }
  async fn txn_status(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnStatusReq) -> CoreKvRes<KvTxnStatusResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_status(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::TxnStatus { shard, epoch, req, reply })
  }
  async fn txn_unlock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq) -> CoreKvRes<()> {
    dispatch_kv_op!(self, shard, self.local_store.txn_unlock(shard, epoch, req.clone()), &self.kv_rel_tx_li, |reply| CoreRelCmd::Unlock { shard, epoch, req, reply })
  }
  async fn txn_get(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnGetReq) -> CoreKvRes<KvTxnGetResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_get(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::TxnGet { shard, epoch, req, reply })
  }
  async fn txn_single_commit(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnPrepareReq, commit_ts: HlcTs) -> CoreKvRes<KvTxnCommitResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_single_commit(shard, epoch, req.clone(), commit_ts), &self.kv_tx_li, |reply| CoreKvCmd::TxnSingleCommit { shard, epoch, req, commit_ts, reply })
  }
  async fn txn_scan(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnScanReq) -> CoreKvRes<KvTxnScanResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_scan(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::TxnScan { shard, epoch, req, reply })
  }
  async fn txn_lock(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnLockReq, deadline: Option<DeadlineMs>) -> CoreKvRes<KvTxnLockResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_lock(shard, epoch, req.clone(), deadline), &self.kv_lock_tx_li, |reply| CoreKvCmd::TxnLock { shard, epoch, req, deadline, reply })
  }
  async fn txn_unlock_pess(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq) -> CoreKvRes<()> {
    dispatch_kv_op!(self, shard, self.local_store.txn_unlock_pess(shard, epoch, req.clone()), &self.kv_rel_tx_li, |reply| CoreRelCmd::UnlockPess { shard, epoch, req, reply })
  }
  async fn txn_delete_range(&self, shard: ShardId, epoch: Option<Epoch>, req: KvTxnDeleteRangeReq) -> CoreKvRes<KvTxnDeleteRangeResp> {
    dispatch_kv_op!(self, shard, self.local_store.txn_delete_range(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::TxnDeleteRange { shard, epoch, req, reply })
  }
  async fn poll_cdc(&self, shard: ShardId, epoch: Option<Epoch>, req: KvPollCdcReq) -> CoreKvRes<KvPollCdcResp> {
    dispatch_kv_op!(self, shard, self.local_store.poll_cdc(shard, epoch, req.clone()), &self.kv_tx_li, |reply| CoreKvCmd::PollCdc { shard, epoch, req, reply })
  }
}

#[cfg(feature = "role-kv")]
async fn serve_core_kv_cmd(store: &ShardKvStore<NodeObjStore, PlatDriver>, cmd: CoreKvCmd) {
  match cmd {
    CoreKvCmd::Get { shard, epoch, key, reply } => { let _ = reply.try_send(store.get(shard, epoch, &key).await); }
    CoreKvCmd::Put { shard, epoch, key, val, reply } => { let _ = reply.try_send(store.put(shard, epoch, key, val).await); }
    CoreKvCmd::Delete { shard, epoch, key, reply } => { let _ = reply.try_send(store.delete(shard, epoch, key).await); }
    CoreKvCmd::Scan { shard, epoch, req, reply } => { let _ = reply.try_send(store.scan(shard, epoch, &req).await); }
    CoreKvCmd::TxnGet { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_get(shard, epoch, req).await); }
    CoreKvCmd::TxnScan { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_scan(shard, epoch, req).await); }
    CoreKvCmd::TxnPrepare { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_prepare(shard, epoch, req).await); }
    CoreKvCmd::TxnSingleCommit { shard, epoch, req, commit_ts, reply } => { let _ = reply.try_send(store.txn_single_commit(shard, epoch, req, commit_ts).await); }
    CoreKvCmd::TxnStatus { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_status(shard, epoch, req).await); }
    CoreKvCmd::TxnDeleteRange { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_delete_range(shard, epoch, req).await); }
    CoreKvCmd::TxnLock { shard, epoch, req, deadline, reply } => { let _ = reply.try_send(store.txn_lock(shard, epoch, req, deadline).await); }
    CoreKvCmd::PollCdc { shard, epoch, req, reply } => { let _ = reply.try_send(store.poll_cdc(shard, epoch, req).await); }
  }
}

#[cfg(feature = "role-kv")]
async fn serve_core_rel_cmd(store: &ShardKvStore<NodeObjStore, PlatDriver>, cmd: CoreRelCmd) {
  match cmd {
    CoreRelCmd::Commit { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_commit(shard, epoch, req).await); }
    CoreRelCmd::Abort { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_abort(shard, epoch, req).await); }
    CoreRelCmd::Unlock { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_unlock(shard, epoch, req).await); }
    CoreRelCmd::UnlockPess { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_unlock_pess(shard, epoch, req).await); }
  }
}

#[cfg(feature = "role-kv")]
struct OwnedSemPermit { sem: Rc<Semaphore> }
#[cfg(feature = "role-kv")]
impl OwnedSemPermit {
  fn from_permit(sem: &Rc<Semaphore>, permit: hio_sync::SemaphorePermit<'_>) -> Self {
    permit.forget();
    Self { sem: Rc::clone(sem) }
  }
}
#[cfg(feature = "role-kv")]
impl Drop for OwnedSemPermit { fn drop(&mut self) { self.sem.add_permit(1); } }

#[cfg(feature = "role-kv")]
struct InFlightGuard { cnt: Rc<Cell<usize>>, done: Rc<Notify> }
#[cfg(feature = "role-kv")]
impl InFlightGuard {
  fn enter(cnt: &Rc<Cell<usize>>, done: &Rc<Notify>) -> Self { cnt.set(cnt.get().saturating_add(1)); Self { cnt: Rc::clone(cnt), done: Rc::clone(done) } }
}
#[cfg(feature = "role-kv")]
impl Drop for InFlightGuard {
  fn drop(&mut self) { let left = self.cnt.get().saturating_sub(1); self.cnt.set(left); if left == 0 { self.done.notify_one(); } }
}

#[cfg(feature = "role-kv")]
#[derive(Clone)]
struct MailboxLoopCtx {
  store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>, stop: Shutdown, tok: AbortToken, cnt: Rc<Cell<usize>>, done: Rc<Notify>,
}

#[cfg(feature = "role-kv")]
fn spawn_sem_mailbox<C: Send + 'static, F, Fut>(
  ctx: MailboxLoopCtx, rx: MAsyncRx<mpmc::Ring<C>>, sem: Rc<Semaphore>, serve: F, label: &str,
) -> Result<ListenerHandle>
where
  F: Fn(Rc<ShardKvStore<NodeObjStore, PlatDriver>>, C) -> Fut + 'static,
  Fut: Future<Output = ()> + 'static,
{
  let serve = Rc::new(serve);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(cmd)) = select(ctx.stop.wait(), rx.recv()).await {
      let Either::Right(Ok(permit)) = select(ctx.stop.wait(), sem.acquire(1)).await else { break };
      let (p, inflight, st, tok, sv) = (
        OwnedSemPermit::from_permit(&sem, permit), InFlightGuard::enter(&ctx.cnt, &ctx.done),
        Rc::clone(&ctx.store), ctx.tok.clone(), Rc::clone(&serve),
      );
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let (_p, _inflight) = (p, inflight);
        let _ = select(tok.aborted(), sv(st, cmd)).await;
      });
    }
    while let Ok(cmd) = rx.try_recv() { drop(cmd); }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv {label} mailbox: {err}")))
}

/// Spawns isolated release, lock-wait, and general bounded concurrent KV mailboxes (`IF148`).
#[cfg(feature = "role-kv")]
pub(super) fn spawn_core_kv_mailbox_loop(
  store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  kv_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
  kv_lock_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
  kv_rel_rx: MAsyncRx<mpmc::Ring<CoreRelCmd>>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (general_sem, lock_sem, unbounded_lock_sem, rel_sem) = (
    Rc::new(Semaphore::new(MAILBOX_GENERAL_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_LOCK_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_UNBOUNDED_LOCK_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_REL_CONCURRENCY)),
  );
  let abort_src = AbortSource::new();
  let ctx = MailboxLoopCtx {
    store, stop: stop.clone(), tok: abort_src.token(), cnt: Rc::new(Cell::new(0)), done: Rc::new(Notify::new()),
  };
  let rel_h = spawn_sem_mailbox(ctx.clone(), kv_rel_rx, Rc::clone(&rel_sem), |s, c| async move { serve_core_rel_cmd(&s, c).await }, "release")?;
  let gen_h = spawn_sem_mailbox(ctx.clone(), kv_rx, Rc::clone(&general_sem), |s, c| async move { serve_core_kv_cmd(&s, c).await }, "general")?;
  let (lctx, lsem, ulsem) = (ctx.clone(), Rc::clone(&lock_sem), Rc::clone(&unbounded_lock_sem));
  let lock_h = try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(mut cmd)) = select(lctx.stop.wait(), kv_lock_rx.recv()).await {
      let up = if matches!(&cmd, CoreKvCmd::TxnLock { deadline: None, .. }) {
        match ulsem.try_acquire(1) {
          Ok(p) => Some(OwnedSemPermit::from_permit(&ulsem, p)),
          Err(_) => {
            if let CoreKvCmd::TxnLock { reply, .. } = &mut cmd { let _ = reply.try_send(Err(KvRpcErr::Timeout)); }
            continue;
          }
        }
      } else { None };
      let lp = if let Ok(p) = lsem.try_acquire(1) { OwnedSemPermit::from_permit(&lsem, p) } else {
        let Either::Right(Ok(p)) = select(lctx.stop.wait(), lsem.acquire(1)).await else { break };
        OwnedSemPermit::from_permit(&lsem, p)
      };
      let (inflight, st, tok) = (InFlightGuard::enter(&lctx.cnt, &lctx.done), Rc::clone(&lctx.store), lctx.tok.clone());
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let (_up, _lp, _inflight) = (up, lp, inflight);
        let _ = select(tok.aborted(), serve_core_kv_cmd(&st, cmd)).await;
      });
    }
    while let Ok(cmd) = kv_lock_rx.try_recv() { drop(cmd); }
    Ok::<(), Error>(())
  }).map_err(|err| Error::Server(format!("failed to spawn kv lock mailbox: {err}")))?;

  try_spawn_local_in(BACKGROUND_GROUP, async move {
    ctx.stop.wait().await;
    abort_src.abort();
    rel_sem.close(); lock_sem.close(); unbounded_lock_sem.close(); general_sem.close();
    let _ = (rel_h.await, lock_h.await, gen_h.await);
    while ctx.cnt.get() > 0 { ctx.done.notified().await; }
    Ok(())
  }).map_err(|err| Error::Server(format!("failed to spawn core kv mailbox loop: {err}")))
}

#[cfg(feature = "role-kv")]
pub(super) struct LeaseRenewArgs<L> {
  pub(super) core_idx: usize, pub(super) spi_node: NodeId,
  pub(super) mesh: KvNodeMesh, pub(super) mgr: NodeShardMgr, pub(super) grant_li: BTreeMap<u64, LeaseGrant>,
  pub(super) lease_client: L, pub(super) renew_seed_li: Vec<SocketAddr>,
}

#[cfg(feature = "role-kv")]
async fn sync_grant_topo(seed_li: &[SocketAddr], core_idx: usize, topo: &NodeTopoCoord, grant: (u64, u64, u64), remove: bool) -> Result<()> {
  let (shard_id, owner, epoch) = grant;
  if !seed_li.is_empty() {
    let (sc, snap) = sync_shard_grant_to_seeds(seed_li, core_idx, shard_id, owner, epoch, remove).await?;
    topo.merge_snapshot(sc, snap).await;
  } else if remove { topo.remove_shard_grant(ShardId::new(shard_id), NodeId::new(owner)).await; }
  else { topo.upsert_shard_grant(ShardId::new(shard_id), NodeId::new(owner), Epoch::new(epoch)).await; }
  Ok(())
}

#[cfg(feature = "role-kv")]
async fn wait_ctrl_or_deadline(
  stop: &Shutdown, ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>, next_renew_at: Option<Instant>,
) -> Either<(), Either<CoreResult<CoreLeaseCmd, RecvErr>, ()>> {
  match next_renew_at {
    Some(dl) => select(stop.wait(), select(ctrl_rx.recv(), sleep(dl.saturating_duration_since(Instant::now())))).await,
    None => match select(stop.wait(), ctrl_rx.recv()).await { Either::Left(()) => Either::Left(()), Either::Right(res) => Either::Right(Either::Left(res)) },
  }
}

#[cfg(feature = "role-kv")]
fn is_terminal_lease_err(err: &DriverErr) -> bool {
  matches!(err, DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_))
}

#[cfg(feature = "role-kv")]
pub(super) fn spawn_lease_renew_loop<L: LeaseSpi + 'static>(args: LeaseRenewArgs<L>, stop: &Shutdown) -> Result<ListenerHandle> {
  let LeaseRenewArgs { core_idx, spi_node, mesh, mgr, grant_li, mut lease_client, renew_seed_li } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let (renew_stop, renew_mesh) = (stop.clone(), mesh);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut active_grant_li = grant_li;
    let renew_step = Duration::from_millis((DEFAULT_LEASE_TTL_MS / 3).max(200));
    let mut next_renew_at = (!active_grant_li.is_empty()).then(|| Instant::now() + renew_step);
    loop {
      match wait_ctrl_or_deadline(&renew_stop, &ctrl_rx, next_renew_at).await {
        Either::Left(()) => break,
        Either::Right(Either::Left(Ok(CoreLeaseCmd::Drain { shard_id, expected_owner, expected_epoch, reply }))) => {
          let res = if expected_owner.is_some_and(|o| o != spi_node.0) {
            Err(Error::Invalid(format!("shard {shard_id} drain owner mismatch: expected {expected_owner:?}, local {}", spi_node.0)))
          } else {
            match active_grant_li.get(&shard_id).copied() {
              Some(grant) if expected_epoch.is_some_and(|exp| grant.epoch.0 != exp) => {
                Err(Error::Invalid(format!("shard {shard_id} stale drain epoch: expected {expected_epoch:?}, current {}", grant.epoch.0)))
              }
              Some(grant) => match lease_client.revoke(grant).await {
                Ok(()) | Err(DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_)) => {
                  active_grant_li.remove(&shard_id);
                  renew_mesh.mark_shard_drained(shard_id).await;
                  sync_grant_topo(&renew_seed_li, core_idx, &renew_mesh.topo, (shard_id, spi_node.0, grant.epoch.0), true)
                    .await.map(|()| grant.epoch.0)
                }
                Err(err) => Err(Error::Server(format!("shard `{shard_id}` revoke failed: {err}"))),
              },
              None => Err(Error::Invalid(format!("shard {shard_id} not held on core {core_idx}"))),
            }
          };
          if active_grant_li.is_empty() { next_renew_at = None; }
          let _ = reply.try_send(res);
        }
        Either::Right(Either::Left(Ok(CoreLeaseCmd::Acquire { shard_id, reply }))) => {
          let sid = ShardId::new(shard_id);
          let live_cur = active_grant_li.get(&shard_id).copied().filter(|cur| {
            mgr.engine_live(sid).is_ok() && mgr.lease(sid).is_some_and(|l| l.epoch == cur.epoch)
          });
          let res = if let Some(cur) = live_cur {
            Ok(cur.epoch.0)
          } else {
            if active_grant_li.remove(&shard_id).is_some() {
              renew_mesh.remove_shard_owner(shard_id).await;
              if renew_seed_li.is_empty() { renew_mesh.topo.remove_shard_grant(sid, spi_node).await; }
            }
            match lease_client.acquire(sid).await {
              Ok(grant) => {
                renew_mesh.register_shard_owner(shard_id, core_idx).await;
                let ep = grant.epoch.0;
                active_grant_li.insert(shard_id, grant);
                if next_renew_at.is_none() { next_renew_at = Some(Instant::now() + renew_step); }
                sync_grant_topo(&renew_seed_li, core_idx, &renew_mesh.topo, (shard_id, grant.owner.0, ep), false)
                  .await.map(|()| ep)
              }
              Err(err) => Err(Error::Server(format!("shard `{shard_id}` acquire failed: {err}"))),
            }
          };
          let _ = reply.try_send(res);
        }
        Either::Right(Either::Left(Err(_))) => break,
        Either::Right(Either::Right(())) => {
          let key_li: Vec<u64> = active_grant_li.keys().copied().collect();
          for sid in key_li {
            if renew_stop.hit() { break; }
            let Some(cur) = active_grant_li.get(&sid).copied() else { continue };
            let Either::Right(renew_res) = select(renew_stop.wait(), lease_client.renew(cur)).await else { break; };
            match renew_res {
              Ok(next) => {
                if renew_seed_li.is_empty() { renew_mesh.topo.upsert_shard_grant(next.shard, next.owner, next.epoch).await; }
                active_grant_li.insert(sid, next);
              }
              Err(ref err) if is_terminal_lease_err(err) => {
                active_grant_li.remove(&sid);
                renew_mesh.remove_shard_owner(sid).await;
                let rm = select(renew_stop.wait(), sync_grant_topo(&renew_seed_li, core_idx, &renew_mesh.topo, (sid, spi_node.0, cur.epoch.0), true)).await;
                if matches!(rm, Either::Left(())) { break; }
              }
              Err(_) => {}
            }
          }
          if renew_stop.hit() { break; }
          next_renew_at = (!active_grant_li.is_empty()).then(|| Instant::now() + renew_step);
        }
      }
    }
    while let Ok(cmd) = ctrl_rx.try_recv() { drop(cmd); }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}

#[cfg(feature = "role-kv")]
pub(super) fn spawn_shard_ctrl_router(mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let (sc_rx, sc_mesh, sc_stop) = (mesh.shard_ctrl_rx.clone(), mesh.clone(), stop.clone());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(sc_stop.wait(), sc_rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(NodeShardCtrlCmd::Drain { shard_id, expected_owner, expected_epoch, reply })) => {
          if let Some(c) = sc_mesh.lookup_shard_owner(shard_id).await && let Some(tx) = sc_mesh.ctrl_tx_li.get(c) {
            let _ = tx.send(CoreLeaseCmd::Drain { shard_id, expected_owner, expected_epoch, reply }).await;
          } else { let _ = reply.try_send(Err(Error::Invalid(format!("shard {shard_id} not held on this node")))); }
        }
        Either::Right(Ok(NodeShardCtrlCmd::Acquire { shard_id, reply })) => {
          let c = usize::try_from(shard_id).unwrap_or(0) % sc_mesh.total_cores;
          if let Some(tx) = sc_mesh.ctrl_tx_li.get(c) { let _ = tx.send(CoreLeaseCmd::Acquire { shard_id, reply }).await; }
          else { let _ = reply.try_send(Err(Error::Server(String::from("no core available for shard acquire")))); }
        }
      }
    }
    while let Ok(cmd) = sc_rx.try_recv() { drop(cmd); }
    Ok(())
  }).map_err(|err| Error::Server(format!("failed to spawn shard ctrl router: {err}")))
}

#[cfg(feature = "role-kv")]
pub(super) fn spawn_kv_rpc_server(
  core_idx: usize, peer_base: SocketAddr, dispatch: NodeCoreKvDispatch, mesh: &KvNodeMesh, stop: &Shutdown,
) -> Result<ListenerHandle> {
  let kv_addr = kv_service_peer_addr(peer_base, 0);
  let ep = PlainEndpoint::bind(current_net_core(), kv_addr, plain_cfg(core_idx))
    .map_err(|err| Error::Server(format!("kv rpc bind `{kv_addr}` failed: {err}")))?;
  let handler = NodePeerRpcHandler::new(KvRpcHandler::new(dispatch), mesh.topo.clone(), Some(mesh.shard_ctrl_tx.clone()));
  let (srv, task_stop) = (RpcServer::new(ep), stop.clone());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let mut serve = pin!(srv.serve(handler));
    match select(task_stop.wait(), &mut serve).await {
      Either::Left(()) => {
        srv.begin_drain();
        serve.await.map_err(|err| Error::Server(format!("kv rpc serve failed: {err}")))?;
        let metrics = srv.metrics();
        if metrics.inflight_streams > 0 || metrics.queued_streams > 0 {
          let _ = hio_exec::timeout(Duration::from_secs(5), async {
            while srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 { sleep(Duration::from_millis(2)).await; }
          }).await;
          hio::yield_now().await;
        }
        Ok(())
      }
      Either::Right(Ok(())) => Ok(()),
      Either::Right(Err(err)) => Err(Error::Server(format!("kv rpc serve failed: {err}"))),
    }
  }).map_err(|err| Error::Server(format!("failed to spawn kv rpc server: {err}")))
}
