//! Dynamic cluster topology RPC (`SVC_TOPO`), seed discovery, peer pool sync, and router refresh (`IF89` + `IF43`).

use core::{result::Result as CoreResult, time::Duration};
use std::collections::BTreeMap;

use anydb_cluster_topo::{
  MemberState, NodeRoleMask, OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoSnapshot,
  TopoView,
};
use anydb_kv_rpc::{KvLocalStore, KvRpcHandler};
use anydb_net::Shutdown;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use hio::{Either, PlatDriver, select, time::sleep, try_spawn_local_in};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, decode_msg, encode_msg,
  send_err, write_frame,
};
use serde::{Deserialize, Serialize};

#[cfg(all(feature = "role-kv", feature = "role-consensus"))]
pub(super) use super::node_topo_sync::{
  TrackedPeers, announce_to_seeds, bind_client_ep_for, fetch_snapshot_from_seeds, sync_peer_pool,
  target_for_kv_client,
};
pub(super) use super::node_topo_sync::{TopoSyncArgs, build_remote_kv_client, spawn_topo_sync_loops};
use super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::error::{Error, Result};

/// Internal topology & shard-control service ID multiplexed on `peer_listen + 0`.
pub const SVC_TOPO: u32 = 0x21;
/// Fetch full authoritative `TopoSnapshot` + `shard_count`.
pub const M_TOPO_SNAPSHOT: u32 = 1;
/// Long-poll waiting until topology version advances past `min_ver`.
pub const M_TOPO_WAIT_UPDATE: u32 = 2;
/// Announce joining/restarted storage member + leased shards to a seed/cluster node.
pub const M_TOPO_ANNOUNCE: u32 = 3;
/// Drain and revoke a locally held shard (`IF43` failover/handoff).
pub const M_SHARD_DRAIN: u32 = 4;
/// Acquire an unassigned/drained shard via `ShardLeaseClient` (`IF43` failover/handoff).
pub const M_SHARD_ACQUIRE: u32 = 5;

const ERR_TOPO_BAD_REQ: u16 = 400;
const ERR_TOPO_UNAVAILABLE: u16 = 503;

/// Wire lease grant record carried in `M_TOPO_ANNOUNCE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireShardGrant {
  pub shard_id: u64,
  pub owner: u64,
  pub epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TopoSnapReq {
  pub min_ver: u64,
  pub wait_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TopoSnapResp {
  pub ok: bool,
  pub ver: u64,
  pub shard_count: u32,
  pub snap_bytes: Vec<u8>,
  pub err: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct TopoAnnounceReq {
  pub node_id: u64,
  pub incarnation: u64,
  pub addr: String,
  pub role_bits: u16,
  pub shard_li: Vec<WireShardGrant>,
}

/// Wire request for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardCtrlReq {
  pub shard_id: u64,
}

/// Wire response for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardCtrlResp {
  pub ok: bool,
  pub epoch: u64,
  pub err: String,
}

/// Cross-core shard drain/acquire command sent to the node's KV coordinator.
pub enum NodeShardCtrlCmd {
  Drain {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
  Acquire {
    shard_id: u64,
    reply: MAsyncTx<mpmc::One<Result<u64>>>,
  },
}

#[derive(Debug, Clone)]
struct MemberRec {
  id: u64,
  incarnation: u64,
  addr: String,
  roles: u16,
  ready_roles: u16,
  active: bool,
}

#[derive(Debug, Clone, Copy)]
struct OverrideRec {
  owner: u64,
  epoch: u64,
}

struct TopoHostInner {
  shard_count: u32,
  ver: u64,
  members: BTreeMap<u64, MemberRec>,
  overrides: BTreeMap<u64, OverrideRec>,
  waiters: Vec<MAsyncTx<mpmc::One<()>>>,
}

/// Member status update pushed into [`NodeTopoCoord`].
#[derive(Debug, Clone)]
pub struct MemberUpdate {
  pub id: NodeId,
  pub incarnation: u64,
  pub addr: String,
  pub roles: NodeRoleMask,
  pub ready_roles: NodeRoleMask,
  pub active: bool,
}

type SnapReplyTx = MAsyncTx<mpmc::One<Result<(u64, u32, TopoSnapshot)>>>;

enum TopoCoordCmd {
  SetShardCount(u32),
  UpsertMember(MemberUpdate),
  UpsertShardGrant { shard: ShardId, owner: NodeId, epoch: Epoch },
  RemoveShardGrant { shard: ShardId, owner: NodeId },
  MergeSnapshot { shard_count: u32, snap: Box<TopoSnapshot> },
  BuildSnapshot(SnapReplyTx),
  WaitForUpdate { min_ver: u64, reply: MAsyncTx<mpmc::One<()>> },
}

/// Authoritative lock-free topology coordinator handle backed by a Core-0 `hio_chan` actor.
#[derive(Clone)]
pub struct NodeTopoCoord {
  cmd_tx: MAsyncTx<mpmc::Ring<TopoCoordCmd>>,
  cmd_rx: MAsyncRx<mpmc::Ring<TopoCoordCmd>>,
  init_shard_count: u32,
  stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  stopped_rx: MAsyncRx<mpmc::Null>,
}

async fn send_topo_cmd(
  tx: &MAsyncTx<mpmc::Ring<TopoCoordCmd>>,
  cmd: TopoCoordCmd,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> bool {
  matches!(select(stopped_rx.recv(), tx.send(cmd)).await, Either::Right(Ok(())))
}

async fn recv_topo_one<T: Send>(
  rx: MAsyncRx<mpmc::One<T>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await {
    Either::Left(_) => None,
    Either::Right(res) => res.ok(),
  }
}

impl NodeTopoCoord {
  /// Creates an empty topology coordinator with `shard_count` virtual shards.
  #[must_use]
  pub fn new(shard_count: u32) -> Self {
    let (cmd_tx, cmd_rx) = mpmc::bounded_async(256);
    let (stx, srx) = mpmc::null_async();
    let (slot_tx, slot_rx) = mpmc::one_async();
    let _ = slot_tx.try_send(stx);
    Self {
      cmd_tx,
      cmd_rx,
      init_shard_count: shard_count.max(1),
      stopped_tx_slot: slot_rx,
      stopped_rx: srx,
    }
  }

  /// Spawns the single `!Send` Core-0 actor owning mutable topology state.
  pub fn spawn_actor(&self, stop: &Shutdown) -> Result<ListenerHandle> {
    let rx = self.cmd_rx.clone();
    let actor_stop = stop.clone();
    let stopped_tx = self.stopped_tx_slot.try_recv().ok();
    let mut inner = TopoHostInner {
      shard_count: self.init_shard_count,
      ver: 0,
      members: BTreeMap::new(),
      overrides: BTreeMap::new(),
      waiters: Vec::new(),
    };
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _stop_guard = stopped_tx;
      loop {
        match select(actor_stop.wait(), rx.recv()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(cmd)) => inner.handle(cmd),
        }
      }
      while let Ok(cmd) = rx.try_recv() {
        drop(cmd);
      }
      inner.waiters.clear();
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo coord actor: {err}")))
  }

  pub async fn set_shard_count(&self, shard_count: u32) {
    let _ = send_topo_cmd(&self.cmd_tx, TopoCoordCmd::SetShardCount(shard_count), &self.stopped_rx).await;
  }

  pub async fn upsert_member(&self, update: MemberUpdate) {
    let _ = send_topo_cmd(&self.cmd_tx, TopoCoordCmd::UpsertMember(update), &self.stopped_rx).await;
  }

  pub async fn upsert_shard_grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch) {
    let _ = send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::UpsertShardGrant { shard, owner, epoch },
      &self.stopped_rx,
    )
    .await;
  }

  pub async fn remove_shard_grant(&self, shard: ShardId, owner: NodeId) {
    let _ = send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::RemoveShardGrant { shard, owner },
      &self.stopped_rx,
    )
    .await;
  }

  pub async fn merge_snapshot(&self, shard_count: u32, snap: TopoSnapshot) {
    let _ = send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::MergeSnapshot { shard_count, snap: Box::new(snap) },
      &self.stopped_rx,
    )
    .await;
  }

  /// Builds a canonical [`TopoSnapshot`] and returns `(ver, shard_count, snap)`.
  pub async fn build_snapshot(&self) -> Result<(u64, u32, TopoSnapshot)> {
    let (reply_tx, reply_rx) = mpmc::one_async();
    if !send_topo_cmd(&self.cmd_tx, TopoCoordCmd::BuildSnapshot(reply_tx), &self.stopped_rx).await {
      return Err(Error::Server(String::from("topology coordinator closed")));
    }
    recv_topo_one(reply_rx, &self.stopped_rx)
      .await
      .ok_or_else(|| Error::Server(String::from("topology snapshot reply dropped")))?
  }

  /// Suspends until topology commit version exceeds `min_ver` or `wait_dur` elapses.
  pub async fn wait_for_update(&self, min_ver: u64, wait_dur: Duration) {
    let (reply_tx, reply_rx) = mpmc::one_async();
    if !send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::WaitForUpdate { min_ver, reply: reply_tx },
      &self.stopped_rx,
    )
    .await
    {
      sleep(wait_dur).await;
      return;
    }
    let _ = select(recv_topo_one(reply_rx, &self.stopped_rx), sleep(wait_dur)).await;
  }
}

impl TopoHostInner {
  fn bump_and_wake(&mut self) {
    self.ver = self.ver.saturating_add(1);
    for w in self.waiters.drain(..) {
      let _ = w.try_send(());
    }
  }

  fn handle(&mut self, cmd: TopoCoordCmd) {
    match cmd {
      TopoCoordCmd::SetShardCount(sc) => {
        if sc > 0 && self.shard_count != sc {
          self.shard_count = sc;
          self.bump_and_wake();
        }
      }
      TopoCoordCmd::UpsertMember(u) => {
        let changed = self.members.get(&u.id.0).is_none_or(|prev| {
          u.incarnation > prev.incarnation
            || (u.incarnation == prev.incarnation
              && (prev.addr != u.addr
                || prev.roles != u.roles.raw()
                || prev.ready_roles != u.ready_roles.raw()
                || prev.active != u.active))
        });
        if changed {
          self.members.insert(
            u.id.0,
            MemberRec {
              id: u.id.0,
              incarnation: u.incarnation,
              addr: u.addr,
              roles: u.roles.raw(),
              ready_roles: u.ready_roles.raw(),
              active: u.active,
            },
          );
          self.bump_and_wake();
        }
      }
      TopoCoordCmd::UpsertShardGrant { shard, owner, epoch } => {
        let accept = self
          .overrides
          .get(&shard.0)
          .is_none_or(|prev| epoch.0 > prev.epoch || (epoch.0 == prev.epoch && prev.owner != owner.0));
        if accept {
          self.overrides.insert(shard.0, OverrideRec { owner: owner.0, epoch: epoch.0 });
          self.bump_and_wake();
        }
      }
      TopoCoordCmd::RemoveShardGrant { shard, owner } => {
        if self.overrides.get(&shard.0).is_some_and(|ov| ov.owner == owner.0) {
          self.overrides.remove(&shard.0);
          self.bump_and_wake();
        }
      }
      TopoCoordCmd::MergeSnapshot { shard_count, snap } => self.merge_snap(shard_count, &snap),
      TopoCoordCmd::BuildSnapshot(reply) => {
        let _ = reply.try_send(self.snapshot());
      }
      TopoCoordCmd::WaitForUpdate { min_ver, reply } => {
        if self.ver > min_ver {
          let _ = reply.try_send(());
        } else {
          self.waiters.push(reply);
        }
      }
    }
  }

  fn merge_snap(&mut self, shard_count: u32, snap: &TopoSnapshot) {
    let mut changed = false;
    if shard_count > 0 && self.shard_count != shard_count {
      self.shard_count = shard_count;
      changed = true;
    }
    for m in &snap.member_li {
      let active = m.state == MemberState::Active;
      let accept = self.members.get(&m.id.0).is_none_or(|prev| {
        m.incarnation > prev.incarnation
          || (m.incarnation == prev.incarnation && (prev.addr != m.addr.as_ref() || prev.active != active))
      });
      if accept {
        self.members.insert(
          m.id.0,
          MemberRec {
            id: m.id.0,
            incarnation: m.incarnation,
            addr: m.addr.as_ref().to_owned(),
            roles: m.roles.raw(),
            ready_roles: m.ready_roles.raw(),
            active,
          },
        );
        changed = true;
      }
    }
    for (shard, ov, _) in &snap.shard_override_li {
      let accept = self.overrides.get(&shard.0).is_none_or(|prev| ov.epoch.0 > prev.epoch);
      if accept {
        self.overrides.insert(shard.0, OverrideRec { owner: ov.owner.0, epoch: ov.epoch.0 });
        changed = true;
      }
    }
    if changed {
      self.bump_and_wake();
    }
  }

  fn snapshot(&self) -> Result<(u64, u32, TopoSnapshot)> {
    let ver = self.ver.max(1);
    let mut view = TopoView::new(64);
    let mut op_li = Vec::with_capacity(self.members.len() + self.overrides.len());
    for m in self.members.values() {
      op_li.push(TopoOp::UpsertMember {
        id: NodeId::new(m.id),
        incarnation: m.incarnation,
        addr: m.addr.clone().into_boxed_str(),
        state: if m.active { MemberState::Active } else { MemberState::Draining },
        roles: NodeRoleMask::from_raw(m.roles),
        ready_roles: NodeRoleMask::from_raw(m.ready_roles),
        last_seen_ms: DeadlineMs::new(1),
      });
    }
    for (sid, ov) in &self.overrides {
      op_li.push(TopoOp::SetShardOverride {
        shard: ShardId::new(*sid),
        entry: OwnerOverride {
          owner: NodeId::new(ov.owner),
          epoch: Epoch::new(ov.epoch),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      });
    }
    view
      .apply_ordered(TopoDelta { ver: TopoVer(1), op_li })
      .map_err(|err| Error::Server(format!("build topo snapshot failed: {err}")))?;
    let mut snap = view.snapshot();
    snap.ver = TopoVer(ver);
    Ok((ver, self.shard_count, snap))
  }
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
  pub fn new(
    kv: KvRpcHandler<S>,
    topo: NodeTopoCoord,
    shard_ctrl: Option<MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  ) -> Self {
    Self { kv, topo, shard_ctrl }
  }
}

impl<S: KvLocalStore + Clone + 'static> RpcHandler<PlatDriver> for NodePeerRpcHandler<S> {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id != SVC_TOPO {
      return self.kv.handle(ctx, first, stream).await;
    }
    match first.method_id {
      M_TOPO_SNAPSHOT => handle_topo_snapshot(&self.topo, &mut stream).await,
      M_TOPO_WAIT_UPDATE => handle_topo_wait(&self.topo, &first.payload, &mut stream).await,
      M_TOPO_ANNOUNCE => handle_topo_announce(&self.topo, &first.payload, &mut stream).await,
      M_SHARD_DRAIN | M_SHARD_ACQUIRE => {
        handle_shard_ctrl(self.shard_ctrl.as_ref(), first.method_id, &first.payload, &mut stream).await
      }
      _ => send_err(&mut stream, SVC_TOPO, first.method_id, 404, "unknown topo method").await,
    }
  }
}

async fn write_topo_ok<T: Serialize>(
  stream: &mut PlainStream<PlatDriver>,
  method_id: u32,
  msg: &T,
) -> RpcResult<()> {
  let json = sonic_rs::to_vec(msg).map_err(|e| hio_rpc::RpcErr::Codec(e.to_string().into()))?;
  let payload = encode_msg(&json)?;
  write_frame(stream, &RpcFrame::new(MsgKind::RespOk, SVC_TOPO, method_id, payload), true).await
}

fn decode_topo_req<T: for<'a> Deserialize<'a>>(payload: &[u8]) -> CoreResult<T, String> {
  let raw: Vec<u8> = decode_msg(payload).map_err(|e| e.to_string())?;
  sonic_rs::from_slice(&raw).map_err(|e| e.to_string())
}

pub(super) async fn call_topo_rpc<Req: Serialize, Resp: for<'a> Deserialize<'a>>(
  client: &RpcClient<PlatDriver>,
  method_id: u32,
  req: &Req,
  timeout: Duration,
) -> CoreResult<Resp, String> {
  let raw_req = sonic_rs::to_vec(req).map_err(|e| e.to_string())?;
  let raw_resp: Vec<u8> = client
    .unary_with_opts(SVC_TOPO, method_id, &raw_req, CallOpts::default().with_timeout(timeout))
    .await
    .map_err(|e| e.to_string())?;
  sonic_rs::from_slice(&raw_resp).map_err(|e| e.to_string())
}

async fn handle_topo_snapshot(
  topo: &NodeTopoCoord,
  stream: &mut PlainStream<PlatDriver>,
) -> RpcResult<()> {
  let resp = match topo.build_snapshot().await {
    Ok((ver, shard_count, snap)) => TopoSnapResp {
      ok: true,
      ver,
      shard_count,
      snap_bytes: snap.encode(),
      err: String::new(),
    },
    Err(err) => TopoSnapResp {
      ok: false,
      ver: 0,
      shard_count: 0,
      snap_bytes: Vec::new(),
      err: err.to_string(),
    },
  };
  write_topo_ok(stream, M_TOPO_SNAPSHOT, &resp).await
}

async fn handle_topo_wait(
  topo: &NodeTopoCoord,
  payload: &[u8],
  stream: &mut PlainStream<PlatDriver>,
) -> RpcResult<()> {
  let req: TopoSnapReq = match decode_topo_req(payload) {
    Ok(r) => r,
    Err(err) => return send_err(stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, ERR_TOPO_BAD_REQ, &err).await,
  };
  topo.wait_for_update(req.min_ver, Duration::from_millis(req.wait_ms.clamp(10, 10_000))).await;
  let resp = match topo.build_snapshot().await {
    Ok((ver, shard_count, snap)) => TopoSnapResp {
      ok: true,
      ver,
      shard_count,
      snap_bytes: snap.encode(),
      err: String::new(),
    },
    Err(err) => TopoSnapResp { ok: false, ver: 0, shard_count: 0, snap_bytes: Vec::new(), err: err.to_string() },
  };
  write_topo_ok(stream, M_TOPO_WAIT_UPDATE, &resp).await
}

async fn handle_topo_announce(
  topo: &NodeTopoCoord,
  payload: &[u8],
  stream: &mut PlainStream<PlatDriver>,
) -> RpcResult<()> {
  let req: TopoAnnounceReq = match decode_topo_req(payload) {
    Ok(r) => r,
    Err(err) => return send_err(stream, SVC_TOPO, M_TOPO_ANNOUNCE, ERR_TOPO_BAD_REQ, &err).await,
  };
  let roles = NodeRoleMask::from_raw(req.role_bits);
  topo
    .upsert_member(MemberUpdate {
      id: NodeId::new(req.node_id),
      incarnation: req.incarnation,
      addr: req.addr,
      roles,
      ready_roles: roles,
      active: true,
    })
    .await;
  for s in req.shard_li {
    topo
      .upsert_shard_grant(ShardId::new(s.shard_id), NodeId::new(s.owner), Epoch::new(s.epoch))
      .await;
  }
  handle_topo_snapshot(topo, stream).await
}

async fn handle_shard_ctrl(
  ctrl: Option<&MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>>,
  method_id: u32,
  payload: &[u8],
  stream: &mut PlainStream<PlatDriver>,
) -> RpcResult<()> {
  let req: ShardCtrlReq = match decode_topo_req(payload) {
    Ok(r) => r,
    Err(err) => return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_BAD_REQ, &err).await,
  };
  let Some(tx) = ctrl else {
    return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_UNAVAILABLE, "node does not host local KV shards").await;
  };
  let (reply_tx, reply_rx) = mpmc::one_async();
  let cmd = if method_id == M_SHARD_DRAIN {
    NodeShardCtrlCmd::Drain { shard_id: req.shard_id, reply: reply_tx }
  } else {
    NodeShardCtrlCmd::Acquire { shard_id: req.shard_id, reply: reply_tx }
  };
  if tx.send(cmd).await.is_err() {
    return send_err(stream, SVC_TOPO, method_id, ERR_TOPO_UNAVAILABLE, "shard control loop closed").await;
  }
  let resp = match reply_rx.recv().await {
    Ok(Ok(epoch)) => ShardCtrlResp { ok: true, epoch, err: String::new() },
    Ok(Err(err)) => ShardCtrlResp { ok: false, epoch: 0, err: err.to_string() },
    Err(_) => ShardCtrlResp { ok: false, epoch: 0, err: String::from("shard control reply dropped") },
  };
  write_topo_ok(stream, method_id, &resp).await
}
