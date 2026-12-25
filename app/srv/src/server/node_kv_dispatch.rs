//! Thread-local KV dispatcher, bounded concurrent core mailbox, remote lease RPC authority, and lease renewal.

#[cfg(feature = "role-kv")]
mod dispatch_impl {
  use core::{cell::{Cell, RefCell}, future::Future, pin::pin, result::Result as CoreResult, time::Duration};
  use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};
  use anydb_cache_hybrid::HybridCache;
  use anydb_kv_rpc::{KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore};
  use anydb_kv_shard::{LeaseAuthority, ShardAuthView, ShardMgr, lease_rpc::{LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp, LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE}};
  #[cfg(feature = "role-consensus")]
  use anydb_kv_shard::lease_rpc::WireLeaseErr;
  use anydb_net::Shutdown;
  use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi, MemberState, NodeRoleMask};
  use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
  use hio::{Either, PlatDriver, current_net_core, select, time::{sleep, timeout}, try_spawn_local_in};
  use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, RecvErr, mpmc};
  use hio_quic_plain::PlainEndpoint;
  use hio_rpc::{CallOpts, RpcClient, RpcErr, RpcServer};
  use hio_sync::{AbortSource, AbortToken, Notify, Semaphore};
  use hlc_clock::HlcTs;
  use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
  use super::super::{
    bootstrap::ListenerHandle,
    node::{ephemeral_bind_for, plain_cfg},
    node_kv::{CoreLeaseCmd, DEFAULT_LEASE_TTL_MS, KvNodeMesh, kv_service_peer_addr},
    node_topo::{NodePeerRpcHandler, NodeShardCtrlCmd, NodeTopoCoord, SeedConnCache, sync_shard_grant_to_seeds_cached},
    obj_adapter::NodeObjStore,
    sched::BACKGROUND_GROUP,
  };
  #[cfg(feature = "role-consensus")]
  use super::super::node_witness::{WitnessLeaseOp, WitnessRelayMesh};
  use crate::error::{Error, Result};

  type CoreKvRes<T> = CoreResult<T, KvRpcErr>;
  type KvReply<T> = MAsyncTx<mpmc::One<CoreKvRes<T>>>;

  const MAILBOX_GENERAL_CONCURRENCY: usize = 64;
  const MAILBOX_LOCK_CONCURRENCY: usize = 4096;
  const MAILBOX_UNBOUNDED_LOCK_CONCURRENCY: usize = 2048;
  const MAILBOX_REL_CONCURRENCY: usize = 128;
  const LEASE_CONNECT_TIMEOUT: Duration = Duration::from_millis(1_000);
  const LEASE_RPC_TIMEOUT: Duration = Duration::from_millis(2_500);
  const LEASE_FAIL_COOLDOWN: Duration = Duration::from_millis(1_500);

  pub struct RpcWitnessLeaseAuthority {
    core_idx: usize, peer_li: Vec<SocketAddr>,
    v4_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>, v6_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
    conn_li: RefCell<Vec<Option<RpcClient<PlatDriver>>>>, fail_until: RefCell<Vec<Option<Instant>>>, active_idx: Cell<usize>,
  }

impl RpcWitnessLeaseAuthority {
  pub fn new(core_idx: usize, peer_li: Vec<SocketAddr>) -> Self {
    let cnt = peer_li.len();
    Self { core_idx, peer_li, v4_ep: RefCell::new(None), v6_ep: RefCell::new(None), conn_li: RefCell::new(vec![None; cnt]), fail_until: RefCell::new(vec![None; cnt]), active_idx: Cell::new(0) }
  }

  fn drop_conn(&self, idx: usize) { if let Some(slot) = self.conn_li.borrow_mut().get_mut(idx) { *slot = None; } }
  fn mark_fail(&self, idx: usize) { if let Some(slot) = self.fail_until.borrow_mut().get_mut(idx) { *slot = Some(Instant::now() + LEASE_FAIL_COOLDOWN); } }
  fn clear_fail(&self, idx: usize) { if let Some(slot) = self.fail_until.borrow_mut().get_mut(idx) { *slot = None; } }

  async fn get_client(&self, idx: usize) -> CoreResult<RpcClient<PlatDriver>, ()> {
    let cached = self.conn_li.borrow().get(idx).and_then(Clone::clone);
    if let Some(cli) = cached {
      if !cli.is_closed() && !cli.is_peer_draining() { return Ok(cli); }
      self.drop_conn(idx);
    }
    let addr = self.peer_li[idx];
    let ep = {
      let (mut v4, mut v6) = (self.v4_ep.borrow_mut(), self.v6_ep.borrow_mut());
      let slot = if addr.is_ipv6() { &mut *v6 } else { &mut *v4 };
      if let Some(e) = slot { Rc::clone(e) } else {
        let e = PlainEndpoint::bind(current_net_core(), ephemeral_bind_for(addr), plain_cfg(self.core_idx)).map(Rc::new).map_err(|_| ())?;
        *slot = Some(Rc::clone(&e)); e
      }
    };
    let Ok(Ok(conn)) = timeout(LEASE_CONNECT_TIMEOUT, ep.connect(addr)).await else { return Err(()); };
    let cli = RpcClient::new(conn);
    if let Some(slot) = self.conn_li.borrow_mut().get_mut(idx) { *slot = Some(cli.clone()); }
    Ok(cli)
  }

  async fn call_peer<Req: icode::Encode>(&self, method_id: u32, req: &Req, failover_on_sent_err: bool) -> DriverResult<LeaseRpcResp> {
    let len = self.peer_li.len();
    if len == 0 { return Err(DriverErr::NoQuorum); }
    let (start, now, mut last_err) = (self.active_idx.get(), Instant::now(), None);
    for off in 0..len {
      let cur = (start + off) % len;
      if self.fail_until.borrow().get(cur).copied().flatten().is_some_and(|dl| now < dl) && (off + 1 < len || last_err.is_some()) {
        continue;
      }
      let Ok(cli) = self.get_client(cur).await else {
        self.mark_fail(cur); self.active_idx.set((cur + 1) % len); last_err.get_or_insert(DriverErr::NoQuorum); continue;
      };
      match timeout(LEASE_RPC_TIMEOUT, cli.unary_with_opts::<Req, LeaseRpcResp>(SVC_LEASE, method_id, req, CallOpts::default().with_timeout(LEASE_RPC_TIMEOUT))).await {
        Ok(Ok(LeaseRpcResp::Err(err))) => {
          self.clear_fail(cur);
          let derr = DriverErr::from(err);
          if matches!(derr, DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }) {
            self.active_idx.set((cur + 1) % len);
            if failover_on_sent_err { last_err = Some(derr); continue; }
          }
          return Err(derr);
        }
        Ok(Ok(resp)) => { self.clear_fail(cur); self.active_idx.set(cur); return Ok(resp); }
        Err(_) | Ok(Err(RpcErr::Timeout | RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Canceled)) => {
          self.drop_conn(cur); self.mark_fail(cur); self.active_idx.set((cur + 1) % len);
          if failover_on_sent_err { last_err.get_or_insert(DriverErr::NoQuorum); continue; }
          return Err(last_err.unwrap_or(DriverErr::NoQuorum));
        }
        Ok(Err(err)) => { self.drop_conn(cur); return Err(DriverErr::Internal(err.to_string().into())); }
      }
    }
    Err(last_err.unwrap_or(DriverErr::NoQuorum))
  }
}

pub enum NodeLeaseAuthority {
  #[cfg(feature = "role-consensus")]
  Local(WitnessRelayMesh, Option<RpcWitnessLeaseAuthority>),
  Rpc(RpcWitnessLeaseAuthority),
}

impl NodeLeaseAuthority {
  async fn call_raw<Req: icode::Encode>(
    &self, method: u32, req: &Req, failover_sent: bool,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseRpcResp> {
    match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay, rpc_opt) => {
        let resp = relay.call_lease(local_op).await;
        if let LeaseRpcResp::Err(WireLeaseErr::NotLeader { .. } | WireLeaseErr::NoQuorum | WireLeaseErr::Fenced) = &resp
          && let Some(rpc) = rpc_opt
        {
          return rpc.call_peer(method, req, failover_sent).await;
        }
        Ok(resp)
      }
      Self::Rpc(rpc) => rpc.call_peer(method, req, failover_sent).await,
    }
  }
  async fn dispatch_grant<Req: icode::Encode>(
    &self, shard: ShardId, method: u32, req: &Req, failover_sent: bool,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseGrant> {
    match self.call_raw(method, req, failover_sent, #[cfg(feature = "role-consensus")] local_op).await? {
      LeaseRpcResp::Grant { owner, epoch, .. } => Ok(LeaseGrant { shard, owner: NodeId(owner), epoch: Epoch(epoch), expire_ms: DeadlineMs(0) }),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease grant rpc response".into())),
    }
  }
}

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
    match self.call_raw(M_LEASE_REVOKE, &req, true, #[cfg(feature = "role-consensus")] WitnessLeaseOp::Revoke { shard: shard.0, owner: owner.0, epoch: epoch.0, seq }).await? {
      LeaseRpcResp::Unit => Ok(()),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease revoke rpc response".into())),
    }
  }
  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let req = LeaseViewReq { shard: shard.0, sync: true };
    match self.call_raw(M_LEASE_VIEW, &req, true, #[cfg(feature = "role-consensus")] WitnessLeaseOp::View { shard: shard.0, sync: true }).await? {
      LeaseRpcResp::View(opt) => Ok(opt.map(|v| {
        let serviceable = v.owner.map(|o| LeaseGrant { shard, owner: NodeId(o), epoch: Epoch(v.epoch), expire_ms: DeadlineMs(v.ttl_ms) });
        (ShardAuthView { fenced_epoch: Epoch(v.fenced_epoch), serviceable }, v.seq)
      })),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal("unexpected lease view rpc response".into())),
    }
  }
}

pub enum KvMeshCmd {
  RegisterShard { shard_id: u64, core_idx: usize }, RemoveShard { shard_id: u64 }, MarkDrained { shard_id: u64 },
  IsDrained { shard_id: u64, reply: MAsyncTx<mpmc::One<bool>> },
  LookupShard { shard_id: u64, reply: MAsyncTx<mpmc::One<Option<usize>>> },
  LookupCount { reply: MAsyncTx<mpmc::One<u64>> }, MarkCoreReady, WaitAllReady { reply: MAsyncTx<mpmc::One<()>> },
}

pub fn spawn_kv_mesh_actor(
  total_cores: usize, rx: MAsyncRx<mpmc::Ring<KvMeshCmd>>, stopped_tx: Option<CloseHandle<mpmc::Null>>, stop: &Shutdown,
) -> Result<ListenerHandle> {
  let actor_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _stop_guard = stopped_tx;
    let (mut shard_core_li, mut drained_shard_li, mut ready_cores, mut lookup_cnt, mut waiter_li) =
      (HashMap::new(), HashSet::new(), 0_usize, 0_u64, Vec::<MAsyncTx<mpmc::One<()>>>::new());
    loop {
      match select(actor_stop.wait(), rx.recv()).await {
        Either::Left(()) | Either::Right(Err(_)) => break,
        Either::Right(Ok(cmd)) => match cmd {
          KvMeshCmd::RegisterShard { shard_id, core_idx } => { drained_shard_li.remove(&shard_id); shard_core_li.insert(shard_id, core_idx); }
          KvMeshCmd::RemoveShard { shard_id } => { shard_core_li.remove(&shard_id); }
          KvMeshCmd::MarkDrained { shard_id } => { shard_core_li.remove(&shard_id); drained_shard_li.insert(shard_id); }
          KvMeshCmd::IsDrained { shard_id, reply } => { let _ = reply.try_send(drained_shard_li.contains(&shard_id)); }
          KvMeshCmd::LookupShard { shard_id, reply } => { lookup_cnt = lookup_cnt.saturating_add(1); let _ = reply.try_send(shard_core_li.get(&shard_id).copied()); }
          KvMeshCmd::LookupCount { reply } => { let _ = reply.try_send(lookup_cnt); }
          KvMeshCmd::MarkCoreReady => {
            ready_cores = ready_cores.saturating_add(1);
            if ready_cores >= total_cores { for w in waiter_li.drain(..) { let _ = w.try_send(()); } }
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
  }).map_err(|err| Error::Server(format!("failed to spawn kv mesh actor: {err}")))
}

/// Bounded per-core general and lock-wait KV operations forwarded across cores (`IF87` + `IF148`).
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
pub enum CoreRelCmd {
  Commit { shard: ShardId, epoch: Option<Epoch>, req: KvTxnCommitReq, reply: KvReply<KvTxnCommitResp> },
  Abort { shard: ShardId, epoch: Option<Epoch>, req: KvTxnAbortReq, reply: KvReply<()> },
  Unlock { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockReq, reply: KvReply<()> },
  UnlockPess { shard: ShardId, epoch: Option<Epoch>, req: KvTxnUnlockPessReq, reply: KvReply<()> },
}

pub type NodeShardMgr = Rc<ShardMgr<NodeObjStore, PlatDriver, HybridCache<NodeObjStore, PlatDriver>>>;

/// Thread-local KV dispatcher routing local shards directly and sibling-core shards via bounded mailboxes (`IF87` + `IF88`).
#[derive(Clone)]
pub struct NodeCoreKvDispatch {
  pub local_core: usize, pub total_cores: usize, pub self_node: NodeId, pub mgr: NodeShardMgr,
  pub local_store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>, pub topo: NodeTopoCoord,
  pub mesh_tx: MAsyncTx<mpmc::Ring<KvMeshCmd>>, pub mesh_stopped_rx: MAsyncRx<mpmc::Null>,
  pub kv_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>, pub kv_lock_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreKvCmd>>>,
  pub kv_rel_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreRelCmd>>>, pub ctrl_tx_li: Vec<MAsyncTx<mpmc::Ring<CoreLeaseCmd>>>,
  pub remote_core_cache: Rc<RefCell<HashMap<u64, usize>>>,
}

async fn send_stop_aware<T: Send>(tx: &MAsyncTx<mpmc::Ring<T>>, msg: T, stopped_rx: &MAsyncRx<mpmc::Null>) -> bool {
  matches!(select(stopped_rx.recv(), tx.send(msg)).await, Either::Right(Ok(())))
}

async fn recv_stop_aware<T: Send>(rx: MAsyncRx<mpmc::One<T>>, stopped_rx: &MAsyncRx<mpmc::Null>) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await { Either::Left(_) => None, Either::Right(res) => res.ok() }
}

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
    if self.is_shard_drained(shard).await { log::warn!("shard {} not held: drained on core {}", shard.0, self.local_core); return Err(KvRpcErr::NotHeld(shard)); }
    let owner_core = usize::try_from(shard.0).unwrap_or(0) % self.total_cores.max(1);
    let Some(ctrl_tx) = self.ctrl_tx_li.get(owner_core) else { return Err(KvRpcErr::NotHeld(shard)); };
    let acq_deadline = Instant::now() + Duration::from_millis(1_500);
    for attempt in 0..8_u8 {
      // Only acquire on demand when authoritative topology assigns `shard` to `self_node` (IF146).
      let (owner, _) = match self.topo.shard_owner(shard).await {
        Ok(Some(pair)) => pair,
        Ok(None) => { log::warn!("shard {} not held: no topo owner (self={})", shard.0, self.self_node); return Err(KvRpcErr::NotHeld(shard)); }
        Err(err) => { log::warn!("shard {} topo lookup unavailable: {err}", shard.0); return Err(KvRpcErr::Unavailable(err.to_string().into())); }
      };
      if owner != self.self_node { log::warn!("shard {} not held: topo owner={} self={}", shard.0, owner, self.self_node); return Err(KvRpcErr::NotHeld(shard)); }
      let (acq_tx, acq_rx) = mpmc::one_async();
      if !send_stop_aware(ctrl_tx, CoreLeaseCmd::Acquire { shard_id: shard.0, reply: acq_tx }, &self.mesh_stopped_rx).await {
        log::warn!("shard {} acquire ctrl closed on core {owner_core}", shard.0);
        return Err(KvRpcErr::Unavailable(format!("shard {} acquire ctrl closed", shard.0).into()));
      }
      match recv_stop_aware(acq_rx, &self.mesh_stopped_rx).await {
        Some(Ok(_)) => {
          if owner_core != self.local_core { self.remote_core_cache.borrow_mut().insert(shard.0, owner_core); }
          return Ok(owner_core);
        }
        Some(Err(err)) => {
          let msg = err.to_string();
          let is_not_held = msg.contains("not held") || msg.contains("acquire fenced");
          let is_retryable = msg.contains("acquire unavailable") || msg.contains("no quorum") || msg.contains("not leader") || msg.contains("wal quorum") || msg.contains("stale epoch") || msg.contains("lease expired");
          if is_retryable && attempt + 1 < 8 && Instant::now() < acq_deadline {
            if matches!(select(self.mesh_stopped_rx.recv(), sleep(Duration::from_millis(100))).await, Either::Left(_)) {
              return Err(KvRpcErr::Unavailable(format!("shard {} acquire interrupted", shard.0).into()));
            }
            continue;
          }
          log::warn!("shard {} acquire failed on core {owner_core} (self={}): {msg}", shard.0, self.self_node);
          return if is_not_held || msg.contains("stale epoch") || msg.contains("lease expired") { Err(KvRpcErr::NotHeld(shard)) }
          else if is_retryable { Err(KvRpcErr::Unavailable(msg.into())) }
          else { Err(KvRpcErr::Internal(msg.into())) };
        }
        None => { log::warn!("shard {} acquire interrupted on core {owner_core}", shard.0); return Err(KvRpcErr::Unavailable(format!("shard {} acquire interrupted", shard.0).into())); }
      }
    }
    Err(KvRpcErr::Unavailable(format!("shard {} acquire retries exhausted", shard.0).into()))
  }

  async fn target_core(&self, shard: ShardId) -> CoreKvRes<usize> {
    if self.total_cores > 1 && let Some(cached) = self.remote_core_cache.borrow().get(&shard.0).copied() && cached != self.local_core {
      return Ok(cached);
    }
    self.resolve_or_acquire_core(shard).await
  }

  async fn forward_chan<C: Send, R: Send>(&self, tx_li: &[MAsyncTx<mpmc::Ring<C>>], core: usize, shard: ShardId, make: impl FnOnce(KvReply<R>) -> C) -> CoreKvRes<R> {
    let Some(tx) = tx_li.get(core) else { return Err(KvRpcErr::NotHeld(shard)); };
    let (rtx, rrx) = mpmc::one_async();
    if !send_stop_aware(tx, make(rtx), &self.mesh_stopped_rx).await { return Err(KvRpcErr::NotHeld(shard)); }
    let res = recv_stop_aware(rrx, &self.mesh_stopped_rx).await.ok_or(KvRpcErr::NotHeld(shard))?;
    if matches!(res, Err(KvRpcErr::NotHeld(_))) {
      self.remote_core_cache.borrow_mut().remove(&shard.0);
      if self.mgr.lease(shard).is_none() {
        let _ = send_stop_aware(&self.mesh_tx, KvMeshCmd::RemoveShard { shard_id: shard.0 }, &self.mesh_stopped_rx).await;
        let _ = self.resolve_or_acquire_core(shard).await;
      }
    }
    res
  }
}

macro_rules! dispatch_kv_op {
  ($self:ident, $shard:expr, $local_call:expr, $tx_li:expr, $make_cmd:expr) => {{
    if $self.mgr.lease($shard).is_some() { return $local_call.await; }
    let core = $self.target_core($shard).await?;
    if core == $self.local_core { return $local_call.await; }
    $self.forward_chan($tx_li, core, $shard, $make_cmd).await
  }};
}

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

async fn serve_core_rel_cmd(store: &ShardKvStore<NodeObjStore, PlatDriver>, cmd: CoreRelCmd) {
  match cmd {
    CoreRelCmd::Commit { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_commit(shard, epoch, req).await); }
    CoreRelCmd::Abort { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_abort(shard, epoch, req).await); }
    CoreRelCmd::Unlock { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_unlock(shard, epoch, req).await); }
    CoreRelCmd::UnlockPess { shard, epoch, req, reply } => { let _ = reply.try_send(store.txn_unlock_pess(shard, epoch, req).await); }
  }
}

struct OwnedSemPermit { sem: Rc<Semaphore> }
impl OwnedSemPermit {
  fn from_permit(sem: &Rc<Semaphore>, permit: hio_sync::SemaphorePermit<'_>) -> Self { permit.forget(); Self { sem: Rc::clone(sem) } }
}
impl Drop for OwnedSemPermit { fn drop(&mut self) { self.sem.add_permit(1); } }

struct InFlightGuard { cnt: Rc<Cell<usize>>, done: Rc<Notify> }
impl InFlightGuard { fn enter(cnt: &Rc<Cell<usize>>, done: &Rc<Notify>) -> Self { cnt.set(cnt.get().saturating_add(1)); Self { cnt: Rc::clone(cnt), done: Rc::clone(done) } } }
impl Drop for InFlightGuard { fn drop(&mut self) { let left = self.cnt.get().saturating_sub(1); self.cnt.set(left); if left == 0 { self.done.notify_one(); } } }

#[derive(Clone)]
struct MailboxLoopCtx { store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>, stop: Shutdown, tok: AbortToken, cnt: Rc<Cell<usize>>, done: Rc<Notify> }

fn spawn_sem_mailbox<C: Send + 'static, F, Fut>(
  ctx: MailboxLoopCtx, rx: MAsyncRx<mpmc::Ring<C>>, sem: Rc<Semaphore>, serve: F, label: &str,
) -> Result<ListenerHandle>
where F: Fn(Rc<ShardKvStore<NodeObjStore, PlatDriver>>, C) -> Fut + 'static, Fut: Future<Output = ()> + 'static {
  let serve = Rc::new(serve);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(cmd)) = select(ctx.stop.wait(), rx.recv()).await {
      let Either::Right(Ok(permit)) = select(ctx.stop.wait(), sem.acquire(1)).await else { break };
      let (p, inflight, st, tok, sv) = (
        OwnedSemPermit::from_permit(&sem, permit), InFlightGuard::enter(&ctx.cnt, &ctx.done),
        Rc::clone(&ctx.store), ctx.tok.clone(), Rc::clone(&serve),
      );
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move { let (_p, _inflight) = (p, inflight); let _ = select(tok.aborted(), sv(st, cmd)).await; });
    }
    while let Ok(cmd) = rx.try_recv() { drop(cmd); }
    Ok::<(), Error>(())
  }).map_err(|err| Error::Server(format!("failed to spawn kv {label} mailbox: {err}")))
}

/// Spawns isolated release, lock-wait, and general bounded concurrent KV mailboxes (`IF148`).
pub fn spawn_core_kv_mailbox_loop(
  store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>, kv_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
  kv_lock_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>, kv_rel_rx: MAsyncRx<mpmc::Ring<CoreRelCmd>>, stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (general_sem, lock_sem, unbounded_lock_sem, rel_sem) = (
    Rc::new(Semaphore::new(MAILBOX_GENERAL_CONCURRENCY)), Rc::new(Semaphore::new(MAILBOX_LOCK_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_UNBOUNDED_LOCK_CONCURRENCY)), Rc::new(Semaphore::new(MAILBOX_REL_CONCURRENCY)),
  );
  let abort_src = AbortSource::new();
  let ctx = MailboxLoopCtx { store, stop: stop.clone(), tok: abort_src.token(), cnt: Rc::new(Cell::new(0)), done: Rc::new(Notify::new()) };
  let rel_h = spawn_sem_mailbox(ctx.clone(), kv_rel_rx, Rc::clone(&rel_sem), |s, c| async move { serve_core_rel_cmd(&s, c).await }, "release")?;
  let gen_h = spawn_sem_mailbox(ctx.clone(), kv_rx, Rc::clone(&general_sem), |s, c| async move { serve_core_kv_cmd(&s, c).await }, "general")?;
  let (lctx, lsem, ulsem) = (ctx.clone(), Rc::clone(&lock_sem), Rc::clone(&unbounded_lock_sem));
  let lock_h = try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(mut cmd)) = select(lctx.stop.wait(), kv_lock_rx.recv()).await {
      let up = if matches!(&cmd, CoreKvCmd::TxnLock { deadline: None, .. }) {
        match ulsem.try_acquire(1) {
          Ok(p) => Some(OwnedSemPermit::from_permit(&ulsem, p)),
          Err(_) => { if let CoreKvCmd::TxnLock { reply, .. } = &mut cmd { let _ = reply.try_send(Err(KvRpcErr::Timeout)); } continue; }
        }
      } else { None };
      let lp = if let Ok(p) = lsem.try_acquire(1) { OwnedSemPermit::from_permit(&lsem, p) } else {
        let Either::Right(Ok(p)) = select(lctx.stop.wait(), lsem.acquire(1)).await else { break };
        OwnedSemPermit::from_permit(&lsem, p)
      };
      let (inflight, st, tok) = (InFlightGuard::enter(&lctx.cnt, &lctx.done), Rc::clone(&lctx.store), lctx.tok.clone());
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move { let (_up, _lp, _inflight) = (up, lp, inflight); let _ = select(tok.aborted(), serve_core_kv_cmd(&st, cmd)).await; });
    }
    while let Ok(cmd) = kv_lock_rx.try_recv() { drop(cmd); }
    Ok::<(), Error>(())
  }).map_err(|err| Error::Server(format!("failed to spawn kv lock mailbox: {err}")))?;

  try_spawn_local_in(BACKGROUND_GROUP, async move {
    ctx.stop.wait().await; abort_src.abort();
    rel_sem.close(); lock_sem.close(); unbounded_lock_sem.close(); general_sem.close();
    let _ = (rel_h.await, lock_h.await, gen_h.await);
    while ctx.cnt.get() > 0 { ctx.done.notified().await; }
    Ok(())
  }).map_err(|err| Error::Server(format!("failed to spawn core kv mailbox loop: {err}")))
}

pub struct LeaseRenewArgs<L> {
  pub core_idx: usize, pub spi_node: NodeId, pub mesh: KvNodeMesh, pub mgr: NodeShardMgr,
  pub grant_li: BTreeMap<u64, LeaseGrant>, pub lease_client: L, pub renew_seed_li: Vec<SocketAddr>,
}

async fn sync_grant_topo(seed_cache: &mut SeedConnCache, seed_li: &[SocketAddr], core_idx: usize, topo: &NodeTopoCoord, grant: (u64, u64, u64), remove: bool) -> Result<()> {
  let (shard_id, owner, epoch) = grant;
  if !seed_li.is_empty() {
    let (sc, snap) = sync_shard_grant_to_seeds_cached(seed_cache, seed_li, core_idx, grant, remove).await?;
    topo.merge_snapshot(sc, snap).await;
  } else if remove { topo.remove_shard_grant(ShardId::new(shard_id), NodeId::new(owner)).await; }
  else { topo.upsert_shard_grant(ShardId::new(shard_id), NodeId::new(owner), Epoch::new(epoch)).await; }
  Ok(())
}

async fn wait_ctrl_or_deadline(stop: &Shutdown, ctrl_rx: &MAsyncRx<mpmc::Ring<CoreLeaseCmd>>, next_renew_at: Option<Instant>) -> Either<(), Either<CoreResult<CoreLeaseCmd, RecvErr>, ()>> {
  match next_renew_at {
    Some(dl) => select(stop.wait(), select(ctrl_rx.recv(), sleep(dl.saturating_duration_since(Instant::now())))).await,
    None => match select(stop.wait(), ctrl_rx.recv()).await { Either::Left(()) => Either::Left(()), Either::Right(res) => Either::Right(Either::Left(res)) },
  }
}

fn is_terminal_lease_err(err: &DriverErr) -> bool { matches!(err, DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_)) }

struct LeaseCtrlCtx<'a, L> {
  core_idx: usize, spi_node: NodeId, mesh: &'a KvNodeMesh, mgr: &'a NodeShardMgr,
  active_grant_li: &'a mut BTreeMap<u64, LeaseGrant>, lease_client: &'a mut L,
  renew_seed_li: &'a [SocketAddr], seed_cache: &'a mut SeedConnCache,
  next_renew_at: &'a mut Option<Instant>, renew_step: Duration,
}

fn should_retry_acquire(err: &DriverErr) -> bool {
  matches!(err, DriverErr::NotLeader { .. } | DriverErr::LeaseExpired) || matches!(err, DriverErr::Io(msg) if msg.contains("wal quorum"))
}

fn format_acquire_err(shard_id: u64, err: &DriverErr) -> Error {
  let tag = if matches!(err, DriverErr::Fenced | DriverErr::StaleEpoch { .. }) { "acquire fenced" }
  else if matches!(err, DriverErr::NoQuorum | DriverErr::Partitioned(_) | DriverErr::NotRoutable(_)) || should_retry_acquire(err) { "acquire unavailable" }
  else { "acquire failed" };
  Error::Server(format!("shard `{shard_id}` {tag}: {err}"))
}

async fn exec_lease_ctrl_cmd<L: LeaseSpi>(ctx: &mut LeaseCtrlCtx<'_, L>, cmd: CoreLeaseCmd) {
  match cmd {
    CoreLeaseCmd::Drain { shard_id, expected_owner, expected_epoch, reply } => {
      let res = if expected_owner.is_some_and(|o| o != ctx.spi_node.0) {
        Err(Error::Invalid(format!("shard {shard_id} drain owner mismatch: expected {expected_owner:?}, local {}", ctx.spi_node.0)))
      } else {
        match ctx.active_grant_li.get(&shard_id).copied() {
          Some(grant) if expected_epoch.is_some_and(|exp| grant.epoch.0 != exp) => {
            Err(Error::Invalid(format!("shard {shard_id} stale drain epoch: expected {expected_epoch:?}, current {}", grant.epoch.0)))
          }
          Some(grant) => match ctx.lease_client.revoke(grant).await {
            Ok(()) | Err(DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_)) => {
              ctx.active_grant_li.remove(&shard_id);
              ctx.mesh.mark_shard_drained(shard_id).await;
              sync_grant_topo(ctx.seed_cache, ctx.renew_seed_li, ctx.core_idx, &ctx.mesh.topo, (shard_id, ctx.spi_node.0, grant.epoch.0), true).await.map(|()| grant.epoch.0)
            }
            Err(err) => Err(Error::Server(format!("shard `{shard_id}` revoke failed: {err}"))),
          },
          None => Err(Error::Invalid(format!("shard {shard_id} not held on core {}", ctx.core_idx))),
        }
      };
      if ctx.active_grant_li.is_empty() { *ctx.next_renew_at = None; }
      let _ = reply.try_send(res);
    }
    CoreLeaseCmd::Acquire { shard_id, reply } => {
      let sid = ShardId::new(shard_id);
      let live_cur = ctx.active_grant_li.get(&shard_id).copied().filter(|cur| {
        ctx.mgr.engine_live(sid).is_ok() && ctx.mgr.lease(sid).is_some_and(|l| l.epoch == cur.epoch)
      });
      let res = if let Some(cur) = live_cur { Ok(cur.epoch.0) } else {
        if ctx.active_grant_li.remove(&shard_id).is_some() {
          ctx.mesh.remove_shard_owner(shard_id).await;
          if ctx.renew_seed_li.is_empty() { ctx.mesh.topo.remove_shard_grant(sid, ctx.spi_node).await; }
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
            if ctx.next_renew_at.is_none() { *ctx.next_renew_at = Some(Instant::now() + ctx.renew_step); }
            sync_grant_topo(ctx.seed_cache, ctx.renew_seed_li, ctx.core_idx, &ctx.mesh.topo, (shard_id, grant.owner.0, ep), false).await.map(|()| ep)
          }
          Err(err) => Err(format_acquire_err(shard_id, &err)),
        }
      };
      let _ = reply.try_send(res);
    }
  }
}

struct InflightTakeoverGuard { sid: u64, set: Rc<RefCell<HashSet<u64>>> }
impl Drop for InflightTakeoverGuard { fn drop(&mut self) { self.set.borrow_mut().remove(&self.sid); } }

fn spawn_orphan_takeover_watcher(spi_node: NodeId, mesh: KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let (w_stop, inflight, sem) = (stop.clone(), Rc::new(RefCell::new(HashSet::<u64>::new())), Rc::new(Semaphore::new(4)));
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let (mut last_ver, mut pending_scan) = (0_u64, false);
    let (mut known_active, mut down_set, mut known_ov) = (HashSet::new(), HashSet::new(), HashMap::<u64, NodeId>::new());
    loop {
      if w_stop.hit() { break; }
      if matches!(select(w_stop.wait(), mesh.topo.wait_for_update(last_ver, Duration::from_secs(30))).await, Either::Left(())) { break; }
      let Ok((_, sc, snap)) = mesh.topo.build_snapshot().await else { break };
      if snap.ver.0 <= last_ver { continue; }
      last_ver = snap.ver.0;
      let mut newly_down = false;
      for m in &snap.member_li {
        if m.id == spi_node { continue; }
        if m.state == MemberState::Down {
          if known_active.contains(&m.id) && down_set.insert(m.id) { newly_down = true; }
          known_active.remove(&m.id);
        } else { down_set.remove(&m.id); known_active.insert(m.id); }
      }
      let mut cur_ov = HashMap::with_capacity(snap.shard_override_li.len());
      for &(shard, ov, _) in &snap.shard_override_li { cur_ov.insert(shard.0, ov.owner); }
      let cleared_down = known_ov.iter().any(|(sid, &prev)| prev != spi_node && !cur_ov.contains_key(sid) && (down_set.contains(&prev) || !known_active.contains(&prev)));
      known_ov = cur_ov;
      if newly_down || cleared_down { pending_scan = true; }
      let self_active = snap.member_li.iter().any(|m| m.id == spi_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA));
      if !self_active || !pending_scan { continue; }
      pending_scan = false;
      for sid in 0..u64::from(sc) {
        if known_ov.contains_key(&sid) || inflight.borrow().contains(&sid) { continue; }
        let Ok(Some((owner, None))) = mesh.topo.shard_owner(ShardId::new(sid)).await else { continue };
        if owner != spi_node || mesh.lookup_shard_owner(sid).await.is_some() { continue; }
        let Some(ctrl_tx) = mesh.ctrl_tx_li.get(usize::try_from(sid).unwrap_or(0) % mesh.total_cores.max(1)).cloned() else { continue };
        inflight.borrow_mut().insert(sid);
        let (t_mesh, t_stop, t_set, t_sem) = (mesh.clone(), w_stop.clone(), Rc::clone(&inflight), Rc::clone(&sem));
        let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
          let _guard = InflightTakeoverGuard { sid, set: t_set };
          let Either::Right(Ok(permit)) = select(t_stop.wait(), t_sem.acquire(1)).await else { return; };
          let _permit = OwnedSemPermit::from_permit(&t_sem, permit);
          for _ in 0..24_u8 {
            if t_stop.hit() { break; }
            let Ok(Some((cur_owner, None))) = t_mesh.topo.shard_owner(ShardId::new(sid)).await else { break };
            if cur_owner != spi_node || t_mesh.lookup_shard_owner(sid).await.is_some() { break; }
            let (rtx, rrx) = mpmc::one_async();
            if !matches!(select(t_stop.wait(), ctrl_tx.send(CoreLeaseCmd::Acquire { shard_id: sid, reply: rtx })).await, Either::Right(Ok(()))) { break; }
            match select(t_stop.wait(), rrx.recv()).await {
              Either::Right(Ok(Ok(_))) => break,
              Either::Right(Ok(Err(err))) if err.to_string().contains("acquire unavailable") => {
                if matches!(select(t_stop.wait(), sleep(Duration::from_millis(250))).await, Either::Left(())) { break; }
              }
              _ => break,
            }
          }
        });
      }
    }
    sem.close(); Ok(())
  }).map_err(|err| Error::Server(format!("failed to spawn orphan takeover watcher: {err}")))
}

pub fn spawn_lease_renew_loop<L: LeaseSpi + 'static>(args: LeaseRenewArgs<L>, stop: &Shutdown) -> Result<ListenerHandle> {
  let LeaseRenewArgs { core_idx, spi_node, mesh, mgr, mut grant_li, mut lease_client, renew_seed_li } = args;
  let ctrl_rx = mesh.ctrl_rx_li[core_idx].clone();
  let orphan_h = if core_idx == 0 { Some(spawn_orphan_takeover_watcher(spi_node, mesh.clone(), stop)?) } else { None };
  let (renew_stop, renew_mesh) = (stop.clone(), mesh);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    let (renew_step, mut seed_cache) = (Duration::from_millis((DEFAULT_LEASE_TTL_MS / 3).max(200)), SeedConnCache::new());
    let mut next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + renew_step);
    let (exp_tx, exp_rx) = mpmc::bounded_async::<(u64, u64)>(256);
    let exp_h = if !renew_seed_li.is_empty() {
      let (e_stop, e_mesh, e_seeds) = (renew_stop.clone(), renew_mesh.clone(), renew_seed_li.clone());
      Some(try_spawn_local_in(BACKGROUND_GROUP, async move {
        let mut cache = SeedConnCache::new();
        while let Either::Right(Ok((sid, ep))) = select(e_stop.wait(), exp_rx.recv()).await {
          let _ = select(e_stop.wait(), sync_grant_topo(&mut cache, &e_seeds, core_idx, &e_mesh.topo, (sid, spi_node.0, ep), true)).await;
        }
        cache.clear(); Ok::<(), Error>(())
      }).map_err(|err| Error::Server(format!("failed to spawn expired shard topo sync: {err}")))?)
    } else { None };
    loop {
      let do_renew = if next_renew_at.is_some_and(|dl| Instant::now() >= dl) { true } else {
        match wait_ctrl_or_deadline(&renew_stop, &ctrl_rx, next_renew_at).await {
          Either::Left(()) | Either::Right(Either::Left(Err(_))) => break,
          Either::Right(Either::Left(Ok(cmd))) => {
            let mut ctx = LeaseCtrlCtx { core_idx, spi_node, mesh: &renew_mesh, mgr: &mgr, active_grant_li: &mut grant_li, lease_client: &mut lease_client, renew_seed_li: &renew_seed_li, seed_cache: &mut seed_cache, next_renew_at: &mut next_renew_at, renew_step };
            exec_lease_ctrl_cmd(&mut ctx, cmd).await; false
          }
          Either::Right(Either::Right(())) => true,
        }
      };
      if do_renew {
        let (mut had_transient_err, key_li): (bool, Vec<u64>) = (false, grant_li.keys().copied().collect());
        for sid in key_li {
          if let Ok(cmd) = ctrl_rx.try_recv() {
            let mut ctx = LeaseCtrlCtx { core_idx, spi_node, mesh: &renew_mesh, mgr: &mgr, active_grant_li: &mut grant_li, lease_client: &mut lease_client, renew_seed_li: &renew_seed_li, seed_cache: &mut seed_cache, next_renew_at: &mut next_renew_at, renew_step };
            exec_lease_ctrl_cmd(&mut ctx, cmd).await;
          }
          if renew_stop.hit() { break; }
          let Some(cur) = grant_li.get(&sid).copied() else { continue };
          let Either::Right(renew_res) = select(renew_stop.wait(), lease_client.renew(cur)).await else { break; };
          match renew_res {
            Ok(next) => {
              if renew_seed_li.is_empty() { renew_mesh.topo.upsert_shard_grant(next.shard, next.owner, next.epoch).await; }
              grant_li.insert(sid, next);
            }
            Err(ref err) if is_terminal_lease_err(err) => {
              grant_li.remove(&sid);
              mgr.remove_held_if_revoked(ShardId::new(sid), cur.epoch);
              renew_mesh.remove_shard_owner(sid).await;
              renew_mesh.topo.remove_shard_grant(ShardId::new(sid), spi_node).await;
              if !renew_seed_li.is_empty() { let _ = exp_tx.try_send((sid, cur.epoch.0)); }
            }
            Err(DriverErr::NoQuorum | DriverErr::NotLeader { .. }) => { had_transient_err = true; break; }
            Err(_) => {}
          }
        }
        if renew_stop.hit() { break; }
        let next_step = if had_transient_err { renew_step.min(Duration::from_millis(250)) } else { renew_step };
        next_renew_at = (!grant_li.is_empty()).then(|| Instant::now() + next_step);
      }
    }
    seed_cache.clear();
    if let Some(h) = exp_h { let _ = h.await; }
    if let Some(h) = orphan_h { let _ = h.await; }
    while let Ok(cmd) = ctrl_rx.try_recv() { drop(cmd); }
    Ok(())
  }).map_err(|err| Error::Server(format!("failed to spawn shard lease renew loop: {err}")))
}

pub fn spawn_shard_ctrl_router(mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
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

pub fn spawn_kv_rpc_server(core_idx: usize, peer_base: SocketAddr, dispatch: NodeCoreKvDispatch, mesh: &KvNodeMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  let kv_addr = kv_service_peer_addr(peer_base, 0);
  let ep = PlainEndpoint::bind(current_net_core(), kv_addr, plain_cfg(core_idx)).map_err(|err| Error::Server(format!("kv rpc bind `{kv_addr}` failed: {err}")))?;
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
          let _ = hio_exec::timeout(Duration::from_secs(5), async { while srv.metrics().inflight_streams > 0 || srv.metrics().queued_streams > 0 { sleep(Duration::from_millis(2)).await; } }).await;
          hio::yield_now().await;
        }
        Ok(())
      }
      Either::Right(res) => res.map_err(|err| Error::Server(format!("kv rpc serve failed: {err}"))),
    }
  }).map_err(|err| Error::Server(format!("failed to spawn kv rpc server: {err}")))
}
}

#[cfg(feature = "role-kv")]
pub use dispatch_impl::{CoreKvCmd, CoreRelCmd, NodeCoreKvDispatch};
#[cfg(feature = "role-kv")]
pub(super) use dispatch_impl::{KvMeshCmd, LeaseRenewArgs, NodeLeaseAuthority, RpcWitnessLeaseAuthority, spawn_core_kv_mailbox_loop, spawn_kv_mesh_actor, spawn_kv_rpc_server, spawn_lease_renew_loop, spawn_shard_ctrl_router};
