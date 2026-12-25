//! Remote witness lease RPC authority and KV mesh readiness actor (`IF145` + `IF146`).

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc, time::Instant};

#[cfg(feature = "role-consensus")]
use anydb_kv_shard::lease_rpc::WireLeaseErr;
use anydb_kv_shard::{
  LeaseAuthority, ShardAuthView,
  lease_rpc::{
    LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
    LeaseViewReq, M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE,
    M_LEASE_VIEW, SVC_LEASE,
  },
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{Either, PlatDriver, current_net_core, select, time::timeout, try_spawn_local_in};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

#[cfg(feature = "role-consensus")]
use super::super::node_witness::{WitnessLeaseOp, WitnessRelayMesh};
use super::super::{
  bootstrap::ListenerHandle,
  node::{ephemeral_bind_for, plain_cfg},
  sched::BACKGROUND_GROUP,
};
use crate::error::{Error, Result};

const LEASE_CONNECT_TIMEOUT: Duration = Duration::from_millis(1_500);
const LEASE_RPC_TIMEOUT: Duration = Duration::from_millis(3_500);
const LEASE_FAIL_COOLDOWN: Duration = Duration::from_millis(5_000);
const LOCAL_LEADER_PEER_PREFER: Duration = Duration::from_secs(30);

struct RpcWitnessLeaseInner {
  core_idx: usize,
  peer_li: Vec<SocketAddr>,
  v4_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  v6_ep: RefCell<Option<Rc<PlainEndpoint<PlatDriver>>>>,
  conn_li: RefCell<Vec<Option<RpcClient<PlatDriver>>>>,
  fail_until: RefCell<Vec<Option<Instant>>>,
  active_idx: Cell<usize>,
}

#[derive(Clone)]
pub struct RpcWitnessLeaseAuthority {
  inner: Rc<RpcWitnessLeaseInner>,
}

impl RpcWitnessLeaseAuthority {
  pub fn new(core_idx: usize, peer_li: Vec<SocketAddr>) -> Self {
    let cnt = peer_li.len();
    Self {
      inner: Rc::new(RpcWitnessLeaseInner {
        core_idx,
        peer_li,
        v4_ep: RefCell::new(None),
        v6_ep: RefCell::new(None),
        conn_li: RefCell::new(vec![None; cnt]),
        fail_until: RefCell::new(vec![None; cnt]),
        active_idx: Cell::new(0),
      }),
    }
  }

  fn drop_conn(&self, idx: usize) {
    if let Some(slot) = self.inner.conn_li.borrow_mut().get_mut(idx) {
      *slot = None;
    }
  }
  fn mark_fail(&self, idx: usize) {
    if let Some(slot) = self.inner.fail_until.borrow_mut().get_mut(idx) {
      *slot = Some(Instant::now() + LEASE_FAIL_COOLDOWN);
    }
  }
  fn clear_fail(&self, idx: usize) {
    if let Some(slot) = self.inner.fail_until.borrow_mut().get_mut(idx) {
      *slot = None;
    }
  }

  async fn get_client(&self, idx: usize) -> CoreResult<RpcClient<PlatDriver>, ()> {
    let cached = self.inner.conn_li.borrow().get(idx).and_then(Clone::clone);
    if let Some(cli) = cached {
      if !cli.is_closed() && !cli.is_peer_draining() {
        return Ok(cli);
      }
      self.drop_conn(idx);
    }
    let addr = self.inner.peer_li[idx];
    let ep = {
      let (mut v4, mut v6) = (self.inner.v4_ep.borrow_mut(), self.inner.v6_ep.borrow_mut());
      let slot = if addr.is_ipv6() { &mut *v6 } else { &mut *v4 };
      if let Some(e) = slot {
        Rc::clone(e)
      } else {
        let e = PlainEndpoint::bind(
          current_net_core(),
          ephemeral_bind_for(addr),
          plain_cfg(self.inner.core_idx),
        )
        .map(Rc::new)
        .map_err(|_| ())?;
        *slot = Some(Rc::clone(&e));
        e
      }
    };
    let Ok(Ok(conn)) = timeout(LEASE_CONNECT_TIMEOUT, ep.connect(addr)).await else {
      return Err(());
    };
    let cli = RpcClient::new(conn);
    if let Some(slot) = self.inner.conn_li.borrow_mut().get_mut(idx) {
      *slot = Some(cli.clone());
    }
    Ok(cli)
  }

  async fn call_peer<Req: icode::Encode>(
    &self,
    method_id: u32,
    req: &Req,
    failover_on_sent_err: bool,
  ) -> DriverResult<LeaseRpcResp> {
    let len = self.inner.peer_li.len();
    if len == 0 {
      return Err(DriverErr::NoQuorum);
    }
    let (start, now, mut last_err) = (self.inner.active_idx.get(), Instant::now(), None);
    for off in 0..len {
      let cur = (start + off) % len;
      if self
        .inner
        .fail_until
        .borrow()
        .get(cur)
        .copied()
        .flatten()
        .is_some_and(|dl| now < dl)
        && (off + 1 < len || last_err.is_some())
      {
        continue;
      }
      let Ok(cli) = self.get_client(cur).await else {
        self.mark_fail(cur);
        self.inner.active_idx.set((cur + 1) % len);
        last_err.get_or_insert(DriverErr::NoQuorum);
        continue;
      };
      match timeout(
        LEASE_RPC_TIMEOUT,
        cli.unary_with_opts::<Req, LeaseRpcResp>(
          SVC_LEASE,
          method_id,
          req,
          CallOpts::default().with_timeout(LEASE_RPC_TIMEOUT),
        ),
      )
      .await
      {
        Ok(Ok(LeaseRpcResp::Err(err))) => {
          let derr = DriverErr::from(err);
          if matches!(
            derr,
            DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }
          ) {
            self.clear_fail(cur);
            self.inner.active_idx.set((cur + 1) % len);
            if failover_on_sent_err {
              last_err = Some(derr);
              continue;
            }
          } else if matches!(derr, DriverErr::Internal(_)) && failover_on_sent_err && len > 1 {
            // Peer may be evicted (`NotVoter`) or finalizing witness reconfiguration; fail over.
            self.mark_fail(cur);
            self.inner.active_idx.set((cur + 1) % len);
            last_err = Some(derr);
            continue;
          } else {
            self.clear_fail(cur);
          }
          return Err(derr);
        }
        Ok(Ok(resp)) => {
          self.clear_fail(cur);
          self.inner.active_idx.set(cur);
          return Ok(resp);
        }
        Err(_)
        | Ok(Err(RpcErr::Timeout | RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Canceled)) => {
          self.drop_conn(cur);
          self.mark_fail(cur);
          self.inner.active_idx.set((cur + 1) % len);
          if failover_on_sent_err {
            last_err.get_or_insert(DriverErr::NoQuorum);
            continue;
          }
          return Err(last_err.unwrap_or(DriverErr::NoQuorum));
        }
        Ok(Err(err)) => {
          self.drop_conn(cur);
          return Err(DriverErr::Internal(err.to_string().into()));
        }
      }
    }
    Err(last_err.unwrap_or(DriverErr::NoQuorum))
  }
}

#[derive(Clone)]
pub enum NodeLeaseAuthority {
  #[cfg(feature = "role-consensus")]
  Local(
    WitnessRelayMesh,
    Option<RpcWitnessLeaseAuthority>,
    Rc<Cell<Option<Instant>>>,
  ),
  Rpc(RpcWitnessLeaseAuthority),
}

impl NodeLeaseAuthority {
  /// Constructs a local-consensus-first lease authority with peer RPC failover.
  #[cfg(feature = "role-consensus")]
  #[must_use]
  pub fn local(relay: WitnessRelayMesh, rpc: Option<RpcWitnessLeaseAuthority>) -> Self {
    Self::Local(relay, rpc, Rc::new(Cell::new(None)))
  }

  async fn call_raw<Req: icode::Encode>(
    &self,
    method: u32,
    req: &Req,
    failover_sent: bool,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseRpcResp> {
    match self {
      #[cfg(feature = "role-consensus")]
      Self::Local(relay, rpc_opt, prefer_peer_until) => {
        if let Some(rpc) = rpc_opt
          && prefer_peer_until
            .get()
            .is_some_and(|dl| Instant::now() < dl)
        {
          match rpc.call_peer(method, req, failover_sent).await {
            Ok(LeaseRpcResp::Err(
              WireLeaseErr::NotLeader { .. } | WireLeaseErr::NoQuorum | WireLeaseErr::Fenced,
            ))
            | Err(DriverErr::NoQuorum | DriverErr::Fenced | DriverErr::NotLeader { .. }) => {
              prefer_peer_until.set(None);
            }
            Ok(resp) => {
              prefer_peer_until.set(Some(Instant::now() + LOCAL_LEADER_PEER_PREFER));
              return Ok(resp);
            }
            Err(err) => return Err(err),
          }
        }
        let resp = relay.call_lease(local_op).await;
        if let LeaseRpcResp::Err(
          WireLeaseErr::NotLeader { .. } | WireLeaseErr::NoQuorum | WireLeaseErr::Fenced,
        ) = &resp
          && let Some(rpc) = rpc_opt
        {
          let peer_res = rpc.call_peer(method, req, failover_sent).await;
          if let Ok(ref peer_resp) = peer_res
            && !matches!(
              peer_resp,
              LeaseRpcResp::Err(
                WireLeaseErr::NotLeader { .. } | WireLeaseErr::NoQuorum | WireLeaseErr::Fenced
              )
            )
          {
            prefer_peer_until.set(Some(Instant::now() + LOCAL_LEADER_PEER_PREFER));
          }
          return peer_res;
        }
        Ok(resp)
      }
      Self::Rpc(rpc) => rpc.call_peer(method, req, failover_sent).await,
    }
  }
  async fn dispatch_grant<Req: icode::Encode>(
    &self,
    shard: ShardId,
    method: u32,
    req: &Req,
    failover_sent: bool,
    #[cfg(feature = "role-consensus")] local_op: WitnessLeaseOp,
  ) -> DriverResult<LeaseGrant> {
    match self
      .call_raw(
        method,
        req,
        failover_sent,
        #[cfg(feature = "role-consensus")]
        local_op,
      )
      .await?
    {
      LeaseRpcResp::Grant { owner, epoch, .. } => Ok(LeaseGrant {
        shard,
        owner: NodeId(owner),
        epoch: Epoch(epoch),
        expire_ms: DeadlineMs(0),
      }),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease grant rpc response".into(),
      )),
    }
  }
}

impl LeaseAuthority for NodeLeaseAuthority {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let req = LeaseBeginHandoffReq {
      shard: shard.0,
      owner: owner.0,
    };
    self
      .dispatch_grant(
        shard,
        M_LEASE_BEGIN_HANDOFF,
        &req,
        true,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::BeginHandoff {
          shard: shard.0,
          owner: owner.0,
        },
      )
      .await
  }
  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let req = LeasePublishReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      ttl_ms,
    };
    self
      .dispatch_grant(
        shard,
        M_LEASE_PUBLISH,
        &req,
        true,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Publish {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          ttl_ms,
        },
      )
      .await
  }
  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let req = LeaseRenewReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      prev_gen,
      ttl_ms,
    };
    self
      .dispatch_grant(
        shard,
        M_LEASE_RENEW,
        &req,
        true,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Renew {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          prev_gen,
          ttl_ms,
        },
      )
      .await
  }
  async fn revoke(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    let req = LeaseRevokeReq {
      shard: shard.0,
      owner: owner.0,
      epoch: epoch.0,
      seq,
    };
    match self
      .call_raw(
        M_LEASE_REVOKE,
        &req,
        true,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::Revoke {
          shard: shard.0,
          owner: owner.0,
          epoch: epoch.0,
          seq,
        },
      )
      .await?
    {
      LeaseRpcResp::Unit => Ok(()),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease revoke rpc response".into(),
      )),
    }
  }
  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let req = LeaseViewReq {
      shard: shard.0,
      sync: true,
    };
    match self
      .call_raw(
        M_LEASE_VIEW,
        &req,
        true,
        #[cfg(feature = "role-consensus")]
        WitnessLeaseOp::View {
          shard: shard.0,
          sync: true,
        },
      )
      .await?
    {
      LeaseRpcResp::View(opt) => Ok(opt.map(|v| {
        let serviceable = v.owner.map(|o| LeaseGrant {
          shard,
          owner: NodeId(o),
          epoch: Epoch(v.epoch),
          expire_ms: DeadlineMs(v.ttl_ms),
        });
        (
          ShardAuthView {
            fenced_epoch: Epoch(v.fenced_epoch),
            serviceable,
          },
          v.seq,
        )
      })),
      LeaseRpcResp::Err(e) => Err(DriverErr::from(e)),
      _ => Err(DriverErr::Internal(
        "unexpected lease view rpc response".into(),
      )),
    }
  }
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
  },
  IsDrained {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<bool>>,
  },
  LookupShard {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<Option<usize>>>,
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
        KvMeshCmd::RemoveShardIfCore { shard_id, core_idx } => {
          if shard_core_li.get(&shard_id).copied() == Some(core_idx) {
            shard_core_li.remove(&shard_id);
          }
        }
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
