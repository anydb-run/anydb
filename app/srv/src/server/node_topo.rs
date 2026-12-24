//! Dynamic cluster topology RPC (`SVC_TOPO`), consensus-backed `TopoView`, and shard control (`IF143` + `IF189` + `IF144`).

use core::{result::Result as CoreResult, time::Duration};
use std::mem;
#[cfg(feature = "role-consensus")]
use std::time::Instant;

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoSnapshot, TopoView,
  decode_endpoint_set,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NodeEndpointSet, NodeId, ShardId, TopoVer};
use hio::{Either, select, time::sleep, try_spawn_local_in};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};
use ihash::{HashMap, HashMapExt};
use serde::{Deserialize, Serialize};

#[cfg(feature = "role-kv")]
pub(super) use super::node_topo_sync::{SeedConnCache, allocate_incarnation_from_seeds, announce_to_seeds, sync_shard_grant_to_seeds_cached};
#[cfg(any(feature = "role-kv", feature = "role-sql", feature = "role-s3", feature = "role-compact", feature = "role-cron", feature = "role-worker", feature = "dns", feature = "mail_send"))]
pub use super::node_topo_sync::{
  NodePeerRpcHandler, TopoSyncArgs, TrackedPeers, bind_client_ep_for, build_remote_kv_client,
  fetch_snapshot_from_seeds, spawn_topo_sync_loops, sync_peer_pool, target_for_kv_client,
};
use super::{bootstrap::ListenerHandle, node::now_ms, sched::BACKGROUND_GROUP};
#[cfg(feature = "role-consensus")]
use super::{node_topo_sync::{sync_payload_to_wire, write_topo_frame}, node_witness::{WitnessRelayMesh, WitnessTopoSync}};
#[cfg(feature = "role-consensus")]
use crate::{config::DaemonCfg, role::ResolvedRoles};
use crate::error::{Error, Result};
#[cfg(any(feature = "role-kv", feature = "role-consensus"))]
pub(super) const DEFAULT_VIRTUAL_SHARD_CNT: u32 = 64;

/// Internal topology & shard-control service ID multiplexed on `peer_listen + 0` / `peer_listen + 2`.
pub const SVC_TOPO: u32 = 0x21;
pub const M_TOPO_SNAPSHOT: u32 = 1;
pub const M_TOPO_WAIT_UPDATE: u32 = 2;
pub const M_TOPO_ANNOUNCE: u32 = 3;
pub const M_SHARD_DRAIN: u32 = 4;
pub const M_SHARD_ACQUIRE: u32 = 5;
pub const M_TOPO_HEARTBEAT: u32 = 6;
pub const M_TOPO_ALLOC_INC: u32 = 7;
pub const M_TOPO_LIFECYCLE: u32 = 8;
pub const M_TOPO_SHARD_OP: u32 = 9;
pub const M_TOPO_UPDATE_ENDPOINTS: u32 = 10;

pub(super) const ERR_TOPO_BAD_REQ: u16 = 400;
pub(super) const ERR_TOPO_UNAVAILABLE: u16 = 503;
const MAX_TOPO_WAITERS: usize = 256;
const MAX_WIRE_DELTA_BYTES: usize = 512 * 1024;
pub(super) const SYNC_STATUS_ERR: u8 = 0;
pub(super) const SYNC_STATUS_UNCHANGED: u8 = 1;
pub(super) const SYNC_STATUS_DELTAS: u8 = 2;
pub(super) const SYNC_STATUS_SNAPSHOT: u8 = 3;
pub(super) const LIFECYCLE_BEGIN_DRAIN: u8 = 1;
pub(super) const LIFECYCLE_MARK_DOWN: u8 = 2;
pub(super) const LIFECYCLE_UPSERT_GRANT: u8 = 3;
pub(super) const LIFECYCLE_REMOVE_GRANT: u8 = 4;
pub(super) const LIFECYCLE_SET_SHARD_COUNT: u8 = 5;

pub(super) type WireLoc = (u16, u16, u16, u8, u8);
pub(super) type WireSnapReq = (u64, u64);
pub(super) type WireSyncResp = (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String);
pub(super) type WireAnnounceReq = (u64, u64, WireLoc, Vec<u8>, u16, u16, bool, Vec<(u64, u64, u64)>);
pub(super) type WireAllocIncReq = (u64, WireLoc, Vec<u8>, u16, u16, bool, u64);
pub(super) type WireAllocIncResp = (bool, u64, u64, u32, Vec<u8>, String);
pub(super) type WireHeartbeatReq = (u64, u64);
pub(super) type WireHeartbeatResp = (bool, String);
pub(super) type WireLifecycleReq = (u8, u64, u64, u64, u64, u32);
pub(super) type WireShardOpReq = (u64, u64, u64, bool);
pub(super) type WireUpdateEndpointsReq = (u64, u64, Vec<u8>, u64, u64);

pub(super) fn decode_wire_net(loc: WireLoc, ep_bytes: &[u8]) -> Result<(Locality, NodeEndpointSet)> {
  let l = Locality::from_raw_parts(loc.0, loc.1, loc.2, loc.3, loc.4).map_err(|e| Error::Invalid(e.to_string()))?;
  let ep = decode_endpoint_set(ep_bytes).map_err(|e| Error::Invalid(e.to_string()))?;
  Ok((l, ep))
}

/// Wire lease grant record carried in `M_TOPO_ANNOUNCE`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireShardGrant { pub shard_id: u64, pub owner: u64, pub epoch: u64 }

#[cfg(feature = "role-kv")]
#[derive(Debug, Clone)]
pub(super) struct TopoAnnounceReq {
  pub node_id: u64, pub incarnation: u64, pub locality: Locality, pub endpoint_li: NodeEndpointSet,
  pub role_bits: u16, pub ready_role_bits: u16, pub active: bool, pub shard_li: Vec<WireShardGrant>,
}
/// Wire request for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ShardCtrlReq { pub shard_id: u64 }
/// Fenced drain wire request carrying expected owner and epoch (`IF158`).
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ShardDrainReq { pub shard_id: u64, #[serde(default)] pub expected_owner: Option<u64>, #[serde(default)] pub expected_epoch: Option<u64> }
/// Wire response for `M_SHARD_DRAIN` / `M_SHARD_ACQUIRE`.
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ShardCtrlResp { pub ok: bool, pub epoch: u64, pub err: String }
/// Cross-core shard drain/acquire command sent to the node's KV coordinator.
pub enum NodeShardCtrlCmd {
  Drain { shard_id: u64, expected_owner: Option<u64>, expected_epoch: Option<u64>, reply: MAsyncTx<mpmc::One<Result<u64>>> },
  Acquire { shard_id: u64, reply: MAsyncTx<mpmc::One<Result<u64>>> },
}
/// Member status update pushed into [`NodeTopoCoord`].
#[derive(Debug, Clone)] pub struct MemberUpdate {
  pub id: NodeId, pub incarnation: u64, pub locality: Locality, pub endpoint_li: NodeEndpointSet,
  pub roles: NodeRoleMask, pub ready_roles: NodeRoleMask, pub active: bool,
}

#[derive(Debug, Clone)]
pub(super) enum TopoSyncPayload { Unchanged { ver: u64, shard_count: u32 }, Deltas { ver: u64, shard_count: u32, delta_li: Vec<TopoDelta> }, Snapshot { ver: u64, shard_count: u32, snap: TopoSnapshot } }

#[derive(Clone)]
enum TopoMut {
  SetShardCount(u32),
  AllocInc { id: NodeId, locality: Locality, endpoint_li: NodeEndpointSet, roles: NodeRoleMask, ready_roles: NodeRoleMask, active: bool, now: u64 },
  Announce { update: MemberUpdate, grant_li: Vec<WireShardGrant>, shard_count: u32, now: u64 },
  UpdateEndpoints { id: NodeId, incarnation: u64, endpoint_li: NodeEndpointSet, expected_ver: TopoVer, now: u64 },
  UpsertGrant { shard: ShardId, owner: NodeId, epoch: Epoch }, RemoveGrant { shard: ShardId, owner: NodeId },
  BeginDrain { id: NodeId, incarnation: u64, now: u64 }, MarkDown { id: NodeId, incarnation: u64, now: u64 },
  MergeSnapshot { shard_count: u32, snap: Box<TopoSnapshot> }, ApplyOps(Vec<TopoOp>),
}

enum TopoMutOut { Inc(u64, u64, u32, TopoSnapshot), Snap(u32, TopoSnapshot), Changed(bool) }

type SyncWaiterReply = MAsyncTx<mpmc::One<Result<TopoSyncPayload>>>;
type MutReply = MAsyncTx<mpmc::One<Result<TopoMutOut>>>;
type OwnedShardsReply = MAsyncTx<mpmc::One<(u32, Vec<u64>)>>;
type RegWaiterOut = CoreResult<Option<u64>, SyncWaiterReply>;
type SnapTuple = (u64, u32, TopoSnapshot);
type ShardOwnerOpt = Option<(NodeId, Option<Epoch>)>;

struct WaiterEntry { id: u64, min_ver: u64, reply: SyncWaiterReply }

struct TopoState { shard_count: u32, view: TopoView, incarnation_hwm_map: HashMap<NodeId, u64>, waiter_li: Vec<WaiterEntry>, next_waiter_id: u64 }

impl TopoState {
  fn new(shard_count: u32) -> Self { Self { shard_count: shard_count.max(1), view: TopoView::default(), incarnation_hwm_map: HashMap::new(), waiter_li: Vec::new(), next_waiter_id: 1 } }
  fn wake_waiters(&mut self) {
    let cur_ver = self.view.ver().0;
    for w in mem::take(&mut self.waiter_li) {
      if w.reply.is_closed() { continue; }
      if cur_ver > w.min_ver { let _ = w.reply.try_send(Ok(self.sync_since(w.min_ver))); } else { self.waiter_li.push(w); }
    }
  }
  fn sweep_closed_waiters(&mut self) -> usize { self.waiter_li.retain(|w| !w.reply.is_closed()); self.waiter_li.len() }
  fn register_waiter(&mut self, min_ver: u64, reply: SyncWaiterReply) -> RegWaiterOut {
    if self.view.ver().0 > min_ver { let _ = reply.try_send(Ok(self.sync_since(min_ver))); return Ok(None); }
    self.sweep_closed_waiters();
    if self.waiter_li.len() >= MAX_TOPO_WAITERS { return Err(reply); }
    let id = self.next_waiter_id;
    self.next_waiter_id = self.next_waiter_id.saturating_add(1).max(1);
    self.waiter_li.push(WaiterEntry { id, min_ver, reply });
    Ok(Some(id))
  }
  fn cancel_waiter(&mut self, waiter_id: u64) { self.waiter_li.retain(|w| w.id != waiter_id && !w.reply.is_closed()); }
  fn clear_waiters(&mut self, err_msg: &str) { for w in self.waiter_li.drain(..) { let _ = w.reply.try_send(Err(Error::Server(err_msg.to_owned()))); } }

  fn rejoin_member(&mut self, u: &MemberUpdate, now: DeadlineMs) -> Result<()> {
    if let Some(ex) = self.view.member(u.id) && ex.state != MemberState::Down {
      self.view.mark_down(u.id, ex.incarnation, now).map_err(|e| Error::Server(e.to_string()))?;
    }
    self.view.join_member_in_locality(u.id, u.incarnation, (u.locality, u.endpoint_li.clone()), u.roles, now).map_err(|e| Error::Server(e.to_string()))?;
    if u.active {
      self.view.activate_member(u.id, u.incarnation, u.ready_roles, now).map_err(|e| Error::Server(e.to_string()))?;
    }
    self.incarnation_hwm_map.insert(u.id, u.incarnation);
    Ok(())
  }

  fn validate_announce(&self, u: &MemberUpdate, grant_li: &[WireShardGrant]) -> Result<()> {
    if u.endpoint_li.validate().is_err() || u.incarnation == 0 || !u.roles.contains(u.ready_roles) {
      return Err(Error::Invalid(String::from("invalid member announce fields")));
    }
    if self.incarnation_hwm_map.get(&u.id).is_some_and(|&hwm| u.incarnation < hwm) {
      return Err(Error::Invalid(format!("stale incarnation {} for node {}", u.incarnation, u.id)));
    }
    if let Some(ex) = self.view.member(u.id) {
      if u.incarnation < ex.incarnation {
        return Err(Error::Invalid(format!("stale incarnation {} < {}", u.incarnation, ex.incarnation)));
      }
      if u.incarnation == ex.incarnation {
        if ex.state == MemberState::Down { return Err(Error::Invalid(String::from("down member cannot reuse incarnation"))); }
        if ex.locality != u.locality || ex.endpoint_li != u.endpoint_li || ex.roles != u.roles {
          return Err(Error::Invalid(String::from("cannot alter locality/endpoints/roles at same incarnation")));
        }
        if u.active && ex.state == MemberState::Draining { return Err(Error::Invalid(String::from("draining member cannot reactivate"))); }
      }
    }
    let mut seen_map: HashMap<u64, u64> = HashMap::with_capacity(grant_li.len());
    for g in grant_li {
      if g.owner != u.id.0 || g.epoch == 0 { return Err(Error::Invalid(format!("invalid grant owner/epoch for shard {}", g.shard_id))); }
      if self.view.shard_max_epoch(ShardId::new(g.shard_id)).is_some_and(|cur| g.epoch <= cur.0) {
        return Err(Error::Invalid(format!("stale or same-epoch grant for shard {}", g.shard_id)));
      }
      if seen_map.insert(g.shard_id, g.epoch).is_some() { return Err(Error::Invalid(format!("duplicate shard {} in announce", g.shard_id))); }
    }
    Ok(())
  }

  fn exec(&mut self, cmd: TopoMut) -> Result<TopoMutOut> {
    match cmd {
      TopoMut::SetShardCount(sc) => { let ch = sc > 0 && self.shard_count != sc; if ch { self.shard_count = sc; self.wake_waiters(); } Ok(TopoMutOut::Changed(ch)) }
      TopoMut::AllocInc { id, locality, endpoint_li, roles, ready_roles, active, now } => {
        if endpoint_li.validate().is_err() || !roles.contains(ready_roles) { return Err(Error::Invalid(String::from("invalid allocate_incarnation args"))); }
        let next_inc = self.incarnation_hwm_map.get(&id).copied().unwrap_or(0).max(self.view.member(id).map_or(0, |m| m.incarnation)).saturating_add(1).max(1);
        let u = MemberUpdate { id, incarnation: next_inc, locality, endpoint_li, roles, ready_roles, active };
        self.rejoin_member(&u, DeadlineMs::new(now))?;
        self.wake_waiters();
        let (ver, sc, snap) = self.snapshot();
        Ok(TopoMutOut::Inc(next_inc, ver, sc, snap))
      }
      TopoMut::Announce { update: u, grant_li, shard_count, now } => {
        self.validate_announce(&u, &grant_li)?;
        let ts = DeadlineMs::new(now);
        let mut changed = shard_count > 0 && self.shard_count != shard_count;
        if changed { self.shard_count = shard_count; }
        match self.view.member(u.id).cloned() {
          None => { self.rejoin_member(&u, ts)?; changed = true; }
          Some(ex) if u.incarnation > ex.incarnation => { self.rejoin_member(&u, ts)?; changed = true; }
          Some(ex) => {
            if u.active && (ex.state == MemberState::Joining || ex.ready_roles != u.ready_roles) {
              self.view.activate_member(u.id, u.incarnation, u.ready_roles, ts).map_err(|e| Error::Server(e.to_string()))?; changed = true;
            } else if !u.active && ex.state == MemberState::Active {
              self.view.begin_drain(u.id, u.incarnation, ts).map_err(|e| Error::Server(e.to_string()))?; changed = true;
            }
          }
        }
        for g in grant_li {
          let ver = self.view.ver();
          let ov = OwnerOverride { owner: NodeId::new(g.owner), epoch: Epoch::new(g.epoch), expire_ms: None, reason: OverrideReason::Failover };
          self.view.set_shard_override_at_ver(ShardId::new(g.shard_id), ov, ver).map_err(|e| Error::Server(e.to_string()))?;
          changed = true;
        }
        if changed { self.wake_waiters(); }
        Ok(TopoMutOut::Snap(self.shard_count, self.view.snapshot()))
      }
      TopoMut::UpdateEndpoints { id, incarnation, endpoint_li, expected_ver, now } => {
        let changed = self.view.update_endpoints(id, incarnation, endpoint_li, expected_ver, DeadlineMs::new(now)).map_err(|e| Error::Server(e.to_string()))?.is_some();
        if changed { self.wake_waiters(); }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::UpsertGrant { shard, owner, epoch } => {
        if self.view.shard_max_epoch(shard).is_some_and(|cur| epoch <= cur) { return Ok(TopoMutOut::Changed(false)); }
        let ver = self.view.ver();
        self.view.set_shard_override_at_ver(shard, OwnerOverride { owner, epoch, expire_ms: None, reason: OverrideReason::Failover }, ver).map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters(); Ok(TopoMutOut::Changed(true))
      }
      TopoMut::RemoveGrant { shard, owner } => {
        if self.view.match_shard_override(shard, DeadlineMs(0)).is_none_or(|(cur, _)| cur != owner) { return Ok(TopoMutOut::Changed(false)); }
        let ver = self.view.ver();
        self.view.clear_shard_override(shard, ver).map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters(); Ok(TopoMutOut::Changed(true))
      }
      TopoMut::BeginDrain { id, incarnation, now } => {
        self.view.begin_drain(id, incarnation, DeadlineMs::new(now)).map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters(); Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MarkDown { id, incarnation, now } => {
        let Some(ex) = self.view.member(id) else { return Ok(TopoMutOut::Changed(false)); };
        if ex.incarnation != incarnation { return Err(Error::Invalid(format!("stale incarnation {incarnation} != {}", ex.incarnation))); }
        if ex.state == MemberState::Down { return Ok(TopoMutOut::Changed(false)); }
        self.view.mark_down(id, incarnation, DeadlineMs::new(now)).map_err(|e| Error::Server(e.to_string()))?;
        let clear_li: Vec<ShardId> = (0..u64::from(self.shard_count)).map(ShardId::new)
          .filter(|&s| self.view.match_shard_override(s, DeadlineMs(0)).is_some_and(|(o, _)| o == id)).collect();
        for s in clear_li { let v = self.view.ver(); self.view.clear_shard_override(s, v).map_err(|e| Error::Server(e.to_string()))?; }
        self.wake_waiters(); Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MergeSnapshot { shard_count, snap } => {
        let mut changed = shard_count > 0 && self.shard_count != shard_count;
        if changed { self.shard_count = shard_count; }
        if snap.ver > self.view.ver() && self.view.install_snapshot(&snap).map_err(|e| Error::Server(e.to_string()))? {
          for m in &snap.member_li {
            if m.incarnation > self.incarnation_hwm_map.get(&m.id).copied().unwrap_or(0) { self.incarnation_hwm_map.insert(m.id, m.incarnation); }
          }
          changed = true;
        }
        if changed { self.wake_waiters(); }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::ApplyOps(op_li) => {
        if op_li.is_empty() { return Ok(TopoMutOut::Changed(false)); }
        let next_ver = TopoVer(self.view.ver().0.saturating_add(1));
        for op in &op_li {
          if let TopoOp::UpsertMember { id, incarnation, .. } = op
            && *incarnation > self.incarnation_hwm_map.get(id).copied().unwrap_or(0) { self.incarnation_hwm_map.insert(*id, *incarnation); }
        }
        let out = self.view.apply_ordered(TopoDelta { ver: next_ver, op_li }).map_err(|e| Error::Server(e.to_string()))?;
        let changed = matches!(out, ApplyOutcome::Applied(ref li) if !li.is_empty());
        if changed { self.wake_waiters(); }
        Ok(TopoMutOut::Changed(changed))
      }
    }
  }

  fn snapshot(&self) -> (u64, u32, TopoSnapshot) { (self.view.ver().0, self.shard_count, self.view.snapshot()) }

  fn sync_since(&self, min_ver: u64) -> TopoSyncPayload {
    let cur_ver = self.view.ver().0;
    if min_ver == 0 { return TopoSyncPayload::Snapshot { ver: cur_ver, shard_count: self.shard_count, snap: self.view.snapshot() }; }
    if cur_ver <= min_ver { return TopoSyncPayload::Unchanged { ver: cur_ver, shard_count: self.shard_count }; }
    if let Some(delta_li) = self.view.deltas_since(TopoVer(min_ver))
      && !delta_li.is_empty()
      && delta_li.iter().map(|d| d.encode().len()).sum::<usize>() <= MAX_WIRE_DELTA_BYTES
    { return TopoSyncPayload::Deltas { ver: cur_ver, shard_count: self.shard_count, delta_li }; }
    TopoSyncPayload::Snapshot { ver: cur_ver, shard_count: self.shard_count, snap: self.view.snapshot() }
  }

  #[cfg(any(feature = "role-consensus", feature = "role-kv"))]
  fn shard_owner(&self, shard: ShardId) -> Option<(NodeId, Option<Epoch>)> {
    if let Some((owner, epoch)) = self.view.match_shard_override(shard, DeadlineMs(0)) { return Some((owner, Some(epoch))); }
    Some((NodeId(self.view.ring()?.route_shard(memento_hash::ShardId(shard.0)).0), None))
  }

  #[cfg(not(any(feature = "role-consensus", feature = "role-kv")))]
  fn shard_owner(&self, shard: ShardId) -> Option<(NodeId, Option<Epoch>)> {
    self.view.match_shard_override(shard, DeadlineMs(0)).map(|(o, e)| (o, Some(e)))
  }

  fn owned_shards_for(&self, id: NodeId) -> (u32, Vec<u64>) {
    let out_li = (0..u64::from(self.shard_count)).filter(|&s| self.shard_owner(ShardId::new(s)).is_some_and(|(o, _)| o == id)).collect();
    (self.shard_count, out_li)
  }
}

enum TopoCoordCmd {
  Mut { cmd: TopoMut, reply: Option<MutReply> },
  BuildSnapshot(MAsyncTx<mpmc::One<Result<SnapTuple>>>),
  OwnedShards { id: NodeId, reply: OwnedShardsReply },
  ShardOwner { shard: ShardId, reply: MAsyncTx<mpmc::One<ShardOwnerOpt>> },
  WaitForSync { min_ver: u64, wid_tx: MAsyncTx<mpmc::One<u64>>, reply: SyncWaiterReply },
  CancelAndSync { waiter_id: u64, min_ver: u64, reply: SyncWaiterReply },
  CancelWaiter { waiter_id: u64 },
  WaiterCount(MAsyncTx<mpmc::One<usize>>),
}

fn handle_coord_cmd(state: &mut TopoState, cmd: TopoCoordCmd) {
  match cmd {
    TopoCoordCmd::Mut { cmd, reply } => { let res = state.exec(cmd); if let Some(tx) = reply { let _ = tx.try_send(res); } }
    TopoCoordCmd::BuildSnapshot(reply) => { let _ = reply.try_send(Ok(state.snapshot())); }
    TopoCoordCmd::OwnedShards { id, reply } => { let _ = reply.try_send(state.owned_shards_for(id)); }
    TopoCoordCmd::ShardOwner { shard, reply } => { let _ = reply.try_send(state.shard_owner(shard)); }
    TopoCoordCmd::WaitForSync { min_ver, wid_tx, reply } => match state.register_waiter(min_ver, reply) {
      Ok(Some(wid)) => { let _ = wid_tx.try_send(wid); }
      Ok(None) => { let _ = wid_tx.try_send(0); }
      Err(rej) => { let _ = wid_tx.try_send(0); let _ = rej.try_send(Err(Error::Server(String::from("too many topology waiters")))); }
    },
    TopoCoordCmd::CancelAndSync { waiter_id, min_ver, reply } => {
      if waiter_id != 0 { state.cancel_waiter(waiter_id); }
      let _ = reply.try_send(Ok(state.sync_since(min_ver)));
    }
    TopoCoordCmd::CancelWaiter { waiter_id } => state.cancel_waiter(waiter_id),
    TopoCoordCmd::WaiterCount(reply) => { let _ = reply.try_send(state.sweep_closed_waiters()); }
  }
}

struct WaiterDropGuard { cmd_tx: MAsyncTx<mpmc::Ring<TopoCoordCmd>>, waiter_id: u64, armed: bool }
impl Drop for WaiterDropGuard {
  fn drop(&mut self) { if self.armed && self.waiter_id != 0 { let _ = self.cmd_tx.try_send(TopoCoordCmd::CancelWaiter { waiter_id: self.waiter_id }); } }
}

/// Authoritative lock-free topology coordinator handle backed by a Core-0 `hio_chan` actor.
#[derive(Clone)]
pub struct NodeTopoCoord {
  cmd_tx: MAsyncTx<mpmc::Ring<TopoCoordCmd>>, cmd_rx: MAsyncRx<mpmc::Ring<TopoCoordCmd>>,
  init_shard_count: u32, stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>, stopped_rx: MAsyncRx<mpmc::Null>,
}

async fn send_topo_cmd(tx: &MAsyncTx<mpmc::Ring<TopoCoordCmd>>, cmd: TopoCoordCmd, stopped_rx: &MAsyncRx<mpmc::Null>) -> bool { matches!(select(stopped_rx.recv(), tx.send(cmd)).await, Either::Right(Ok(()))) }
async fn recv_topo_one<T: Send>(rx: MAsyncRx<mpmc::One<T>>, stopped_rx: &MAsyncRx<mpmc::Null>) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await { Either::Left(_) => None, Either::Right(res) => res.ok() }
}

impl NodeTopoCoord {
  /// Creates an empty topology coordinator with `shard_count` virtual shards.
  #[must_use]
  pub fn new(shard_count: u32) -> Self {
    let (cmd_tx, cmd_rx) = mpmc::bounded_async(256);
    let (stx, srx) = mpmc::null_async();
    let (slot_tx, slot_rx) = mpmc::one_async();
    let _ = slot_tx.try_send(stx);
    Self { cmd_tx, cmd_rx, init_shard_count: shard_count.max(1), stopped_tx_slot: slot_rx, stopped_rx: srx }
  }

  /// Spawns the single `!Send` Core-0 actor owning authoritative [`TopoView`] state.
  pub fn spawn_actor(&self, stop: &Shutdown) -> Result<ListenerHandle> {
    let (rx, actor_stop, stopped_tx) = (self.cmd_rx.clone(), stop.clone(), self.stopped_tx_slot.try_recv().ok());
    let mut state = TopoState::new(self.init_shard_count);
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _stop_guard = stopped_tx;
      loop {
        match select(actor_stop.wait(), rx.recv()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(cmd)) => handle_coord_cmd(&mut state, cmd),
        }
      }
      while let Ok(cmd) = rx.try_recv() { drop(cmd); }
      state.clear_waiters("topology coordinator stopped");
      Ok(())
    }).map_err(|err| Error::Server(format!("failed to spawn topo coord actor: {err}")))
  }

  async fn request_cmd<R: Send>(&self, make: impl FnOnce(MAsyncTx<mpmc::One<R>>) -> TopoCoordCmd, label: &str) -> Result<R> {
    let (tx, rx) = mpmc::one_async();
    if !send_topo_cmd(&self.cmd_tx, make(tx), &self.stopped_rx).await { return Err(Error::Server(String::from("topology coordinator closed"))); }
    recv_topo_one(rx, &self.stopped_rx).await.ok_or_else(|| Error::Server(format!("{label} reply dropped")))
  }

  async fn call_mut(&self, cmd: TopoMut, label: &str) -> Result<TopoMutOut> {
    self.request_cmd(|reply| TopoCoordCmd::Mut { cmd, reply: Some(reply) }, label).await?
  }

  async fn send_mut(&self, cmd: TopoMut) { let _ = send_topo_cmd(&self.cmd_tx, TopoCoordCmd::Mut { cmd, reply: None }, &self.stopped_rx).await; }
  pub async fn set_shard_count(&self, shard_count: u32) { self.send_mut(TopoMut::SetShardCount(shard_count)).await; }
  pub async fn upsert_member(&self, update: MemberUpdate) { self.send_mut(TopoMut::Announce { update, grant_li: Vec::new(), shard_count: 0, now: now_ms() }).await; }
  pub async fn upsert_shard_grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch) { self.send_mut(TopoMut::UpsertGrant { shard, owner, epoch }).await; }
  pub async fn remove_shard_grant(&self, shard: ShardId, owner: NodeId) { self.send_mut(TopoMut::RemoveGrant { shard, owner }).await; }
  pub async fn merge_snapshot(&self, shard_count: u32, snap: TopoSnapshot) { self.send_mut(TopoMut::MergeSnapshot { shard_count, snap: Box::new(snap) }).await; }

  pub async fn allocate_incarnation(&self, id: NodeId, net: (Locality, NodeEndpointSet), roles: NodeRoleMask, ready_roles: NodeRoleMask, active: bool) -> Result<u64> {
    let (inc, _, _, _) = self.allocate_incarnation_with_snapshot(id, net, roles, ready_roles, active).await?;
    Ok(inc)
  }
  pub async fn allocate_incarnation_with_snapshot(&self, id: NodeId, net: (Locality, NodeEndpointSet), roles: NodeRoleMask, ready_roles: NodeRoleMask, active: bool) -> Result<(u64, u64, u32, TopoSnapshot)> {
    let (locality, endpoint_li) = net;
    match self.call_mut(TopoMut::AllocInc { id, locality, endpoint_li, roles, ready_roles, active, now: now_ms() }, "alloc_inc").await? {
      TopoMutOut::Inc(inc, ver, sc, snap) => Ok((inc, ver, sc, snap)),
      _ => Err(Error::Server(String::from("unexpected alloc_inc reply"))),
    }
  }

  pub async fn authoritative_announce(&self, update: MemberUpdate, grant_li: Vec<WireShardGrant>, shard_count: u32) -> Result<(u32, TopoSnapshot)> {
    match self.call_mut(TopoMut::Announce { update, grant_li, shard_count, now: now_ms() }, "announce").await? {
      TopoMutOut::Snap(sc, snap) => Ok((sc, snap)),
      _ => Err(Error::Server(String::from("unexpected announce reply"))),
    }
  }

  pub async fn update_member_endpoints(&self, id: NodeId, incarnation: u64, endpoint_li: NodeEndpointSet, expected_ver: TopoVer) -> Result<bool> {
    Ok(matches!(self.call_mut(TopoMut::UpdateEndpoints { id, incarnation, endpoint_li, expected_ver, now: now_ms() }, "update_endpoints").await?, TopoMutOut::Changed(true)))
  }

  pub async fn begin_drain_member(&self, id: NodeId, incarnation: u64) -> Result<()> { self.call_mut(TopoMut::BeginDrain { id, incarnation, now: now_ms() }, "begin_drain").await.map(|_| ()) }
  pub async fn mark_down_member(&self, id: NodeId, incarnation: u64) -> Result<()> { self.call_mut(TopoMut::MarkDown { id, incarnation, now: now_ms() }, "mark_down").await.map(|_| ()) }
  pub async fn apply_ops(&self, op_li: Vec<TopoOp>) -> Result<bool> { Ok(matches!(self.call_mut(TopoMut::ApplyOps(op_li), "apply_ops").await?, TopoMutOut::Changed(true))) }

  pub async fn build_snapshot(&self) -> Result<(u64, u32, TopoSnapshot)> { self.request_cmd(TopoCoordCmd::BuildSnapshot, "snapshot").await? }
  pub async fn snapshot(&self) -> Result<(u32, TopoSnapshot)> { let (_, sc, snap) = self.build_snapshot().await?; Ok((sc, snap)) }
  pub async fn owned_shards_for(&self, id: NodeId) -> Result<(u32, Vec<u64>)> { self.request_cmd(|reply| TopoCoordCmd::OwnedShards { id, reply }, "owned").await }
  pub async fn shard_owner(&self, shard: ShardId) -> Result<Option<(NodeId, Option<Epoch>)>> { self.request_cmd(|reply| TopoCoordCmd::ShardOwner { shard, reply }, "owner").await }
  pub async fn pending_waiter_count(&self) -> Result<usize> { Ok(self.request_cmd(TopoCoordCmd::WaiterCount, "waiters").await.unwrap_or(0)) }
  pub async fn wait_for_update(&self, min_ver: u64, wait_dur: Duration) { let _ = self.wait_for_sync(min_ver, wait_dur).await; }

  pub(super) async fn wait_for_sync(&self, min_ver: u64, wait_dur: Duration) -> Result<TopoSyncPayload> {
    let ((wid_tx, wid_rx), (reply_tx, reply_rx)) = (mpmc::one_async(), mpmc::one_async());
    if !send_topo_cmd(&self.cmd_tx, TopoCoordCmd::WaitForSync { min_ver, wid_tx, reply: reply_tx }, &self.stopped_rx).await { return Err(Error::Server(String::from("topology coordinator closed"))); }
    let wid = recv_topo_one(wid_rx, &self.stopped_rx).await.ok_or_else(|| Error::Server(String::from("closed")))?;
    let mut guard = WaiterDropGuard { cmd_tx: self.cmd_tx.clone(), waiter_id: wid, armed: wid != 0 };
    match select(recv_topo_one(reply_rx, &self.stopped_rx), sleep(wait_dur)).await {
      Either::Left(Some(res)) => { guard.armed = false; res }
      Either::Left(None) => { guard.armed = false; Err(Error::Server(String::from("topology coordinator closed"))) }
      Either::Right(()) => { guard.armed = false; self.request_cmd(|reply| TopoCoordCmd::CancelAndSync { waiter_id: wid, min_ver, reply }, "cancel sync").await? }
    }
  }
}

#[cfg(feature = "role-consensus")]
mod witness_topo {
  use core::{cell::RefCell, future::Future, pin::Pin};
  use std::rc::Rc;

  use anydb_cluster_consensus::{WitnessExtHandler, lease_sm::{host::WitnessLeaseOp, rpc::LeaseRpcResp}};
  use anydb_spi_cluster::{DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
  use hio::PlatDriver;
  use hio_quic_plain::PlainStream;
  use hio_rpc::{CallCtx, RpcFrame, RpcResult, decode_msg, encode_msg, send_err};
  use hio_sync::Notify;

  use super::*;

  type RpcFuture<'a> = Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>>;
  const CONSENSUS_PROPOSE_TIMEOUT: Duration = Duration::from_secs(5);
  const HEARTBEAT_TIMEOUT: Duration = Duration::from_millis(2_500);
  const HEARTBEAT_SWEEP_INTERVAL: Duration = Duration::from_millis(250);

  #[derive(Clone, icode::Encode, icode::Decode)] struct WireTopoLog { req_id: u64, cmd: WireTopoCmd }
  #[derive(Clone, icode::Encode, icode::Decode)] enum WireTopoCmd {
    SetShardCount { shard_count: u32 },
    AllocInc { id: u64, loc: WireLoc, ep_bytes: Vec<u8>, roles: u16, ready_roles: u16, active: bool, now_ms: u64 },
    Announce { id: u64, incarnation: u64, loc: WireLoc, ep_bytes: Vec<u8>, roles: u16, ready_roles: u16, active: bool, now_ms: u64, grant_li: Vec<(u64, u64, u64)> },
    UpdateEndpoints { id: u64, incarnation: u64, ep_bytes: Vec<u8>, expected_ver: u64, now_ms: u64 },
    UpsertGrant { shard: u64, owner: u64, epoch: u64 }, RemoveGrant { shard: u64, owner: u64 },
    BeginDrain { id: u64, incarnation: u64, now_ms: u64 }, MarkDown { id: u64, incarnation: u64, now_ms: u64 },
  }
  #[derive(Clone, icode::Encode, icode::Decode)] struct WireTopoSnapshotBlob { shard_count: u32, snap_bytes: Vec<u8>, hwm_li: Vec<(u64, u64)> }

  struct WitnessTopoHost {
    node_id: u32, state: TopoState, relay: WitnessRelayMesh, next_req_seq: u64,
    pending_map: HashMap<u64, MutReply>, key_req_map: HashMap<SpiValueKey, u64>,
    early_drop_map: HashMap<SpiValueKey, DropReason>, fenced: bool, committed_slot: Option<SpiSlot>,
    hb_map: HashMap<NodeId, (u64, Instant)>, inflight_down_map: HashMap<NodeId, u64>, hb_wake: Rc<Notify>,
  }

  struct DropGuard<F: FnOnce()> { on_drop: Option<F> }
  impl<F: FnOnce()> Drop for DropGuard<F> { fn drop(&mut self) { if let Some(f) = self.on_drop.take() { f(); } } }

  impl WitnessTopoHost {
    fn apply_wire_cmd(&mut self, cmd: WireTopoCmd) -> Result<TopoMutOut> {
      let mut_cmd = match cmd {
        WireTopoCmd::SetShardCount { shard_count } => TopoMut::SetShardCount(shard_count),
        WireTopoCmd::AllocInc { id, loc, ep_bytes, roles, ready_roles, active, now_ms } => {
          let (locality, endpoint_li) = decode_wire_net(loc, &ep_bytes)?;
          TopoMut::AllocInc { id: NodeId::new(id), locality, endpoint_li, roles: NodeRoleMask::from_raw(roles), ready_roles: NodeRoleMask::from_raw(ready_roles), active, now: now_ms }
        }
        WireTopoCmd::Announce { id, incarnation, loc, ep_bytes, roles, ready_roles, active, now_ms, grant_li } => {
          let (locality, endpoint_li) = decode_wire_net(loc, &ep_bytes)?;
          let update = MemberUpdate { id: NodeId::new(id), incarnation, locality, endpoint_li, roles: NodeRoleMask::from_raw(roles), ready_roles: NodeRoleMask::from_raw(ready_roles), active };
          TopoMut::Announce { update, grant_li: grant_li.into_iter().map(|(shard_id, owner, epoch)| WireShardGrant { shard_id, owner, epoch }).collect(), shard_count: 0, now: now_ms }
        }
        WireTopoCmd::UpdateEndpoints { id, incarnation, ep_bytes, expected_ver, now_ms } => TopoMut::UpdateEndpoints {
          id: NodeId::new(id), incarnation, endpoint_li: decode_endpoint_set(&ep_bytes).map_err(|e| Error::Invalid(e.to_string()))?, expected_ver: TopoVer(expected_ver), now: now_ms,
        },
        WireTopoCmd::UpsertGrant { shard, owner, epoch } => TopoMut::UpsertGrant { shard: ShardId::new(shard), owner: NodeId::new(owner), epoch: Epoch::new(epoch) },
        WireTopoCmd::RemoveGrant { shard, owner } => TopoMut::RemoveGrant { shard: ShardId::new(shard), owner: NodeId::new(owner) },
        WireTopoCmd::BeginDrain { id, incarnation, now_ms } => TopoMut::BeginDrain { id: NodeId::new(id), incarnation, now: now_ms },
        WireTopoCmd::MarkDown { id, incarnation, now_ms } => TopoMut::MarkDown { id: NodeId::new(id), incarnation, now: now_ms },
      };
      self.state.exec(mut_cmd)
    }

    fn encode_snapshot(&self) -> Vec<u8> {
      let (_, sc, snap) = self.state.snapshot();
      let hwm_li = self.state.incarnation_hwm_map.iter().map(|(k, v)| (k.0, *v)).collect();
      icode::encode(&WireTopoSnapshotBlob { shard_count: sc, snap_bytes: snap.encode(), hwm_li })
    }

    fn install_snapshot_blob(&mut self, bytes: &[u8]) {
      if !bytes.is_empty() && let Ok(blob) = icode::decode::<WireTopoSnapshotBlob>(bytes) && let Ok(snap) = TopoSnapshot::decode(&blob.snap_bytes) {
        let _ = self.state.exec(TopoMut::MergeSnapshot { shard_count: blob.shard_count, snap: Box::new(snap) });
        for (nid, hwm) in blob.hwm_li {
          let id = NodeId::new(nid);
          if hwm > self.state.incarnation_hwm_map.get(&id).copied().unwrap_or(0) { self.state.incarnation_hwm_map.insert(id, hwm); }
        }
      }
    }

    fn apply_sync_event(&mut self, ev: WitnessTopoSync) {
      match ev {
        WitnessTopoSync::Commit { slot, payload } => {
          self.committed_slot = Some(slot);
          if let Ok(log) = icode::decode::<WireTopoLog>(&payload) {
            let out = self.apply_wire_cmd(log.cmd); self.key_req_map.retain(|_, v| *v != log.req_id);
            if let Some(tx) = self.pending_map.remove(&log.req_id) { let _ = tx.try_send(out); }
          }
        }
        WitnessTopoSync::Snapshot { through, state_byte } => { self.committed_slot = Some(through); self.install_snapshot_blob(&state_byte); }
        WitnessTopoSync::ConfigChanged { slot } => { self.committed_slot = Some(slot); }
        WitnessTopoSync::State { committed_slot, fenced } => {
          if let Some(slot) = committed_slot { self.committed_slot = Some(slot); }
          if fenced && !self.fenced {
            self.fenced = true; self.key_req_map.clear(); self.early_drop_map.clear(); self.hb_map.clear(); self.inflight_down_map.clear();
            for (_, tx) in self.pending_map.drain() { let _ = tx.try_send(Err(Error::Server(String::from("witness fenced")))); }
            self.state.clear_waiters("witness fenced");
          }
        }
        WitnessTopoSync::ProposalDropped { key, reason } => {
          if let Some(req_id) = self.key_req_map.remove(&key) {
            if let Some(tx) = self.pending_map.remove(&req_id) { let _ = tx.try_send(Err(Error::Server(format!("witness topo proposal dropped: {reason:?}")))); }
          } else if !self.pending_map.is_empty() { if self.early_drop_map.len() >= 256 { self.early_drop_map.clear(); } self.early_drop_map.insert(key, reason); }
        }
      }
    }

    fn record_heartbeat(&mut self, nid: u64, inc: u64) -> WireHeartbeatResp {
      if self.fenced { return (false, String::from("witness fenced")); }
      match self.state.view.member(NodeId::new(nid)) {
        Some(m) if m.incarnation == inc && m.state != MemberState::Down => {
          let was_empty = self.hb_map.is_empty();
          self.hb_map.insert(NodeId::new(nid), (inc, Instant::now()));
          if was_empty { self.hb_wake.notify_one(); }
          (true, String::new())
        }
        _ => (false, String::from("stale or down member heartbeat")),
      }
    }
  }

  fn collect_expired_heartbeats(host: &Rc<RefCell<WitnessTopoHost>>) -> Vec<(NodeId, u64)> {
    let now = Instant::now();
    let mut h = host.borrow_mut();
    if h.fenced { h.hb_map.clear(); h.inflight_down_map.clear(); return Vec::new(); }
    let self_nid = NodeId::new(u64::from(h.node_id));
    let (mut expired, mut stale_ids) = (Vec::new(), Vec::new());
    for (&nid, &(inc, last_at)) in &h.hb_map {
      if nid == self_nid { stale_ids.push(nid); continue; }
      match h.state.view.member(nid) {
        Some(m) if m.incarnation == inc && m.state != MemberState::Down => {
          if now.duration_since(last_at) >= HEARTBEAT_TIMEOUT && h.inflight_down_map.get(&nid).copied() != Some(inc) { expired.push((nid, inc)); }
        }
        _ => stale_ids.push(nid),
      }
    }
    for nid in stale_ids { h.hb_map.remove(&nid); }
    for &(nid, inc) in &expired { h.inflight_down_map.insert(nid, inc); }
    expired
  }

  async fn propose_topo_cmd(host: &Rc<RefCell<WitnessTopoHost>>, cmd: WireTopoCmd, stop: &Shutdown) -> Result<TopoMutOut> {
    let (relay, req_id, payload, reply_rx) = {
      let mut h = host.borrow_mut();
      if h.fenced { return Err(Error::Server(String::from("witness node is fenced"))); }
      let seq = h.next_req_seq;
      h.next_req_seq = seq.saturating_add(1).max(1);
      let req_id = (u64::from(h.node_id) << 32) | (seq & 0xFFFF_FFFF);
      let (tx, rx) = mpmc::one_async();
      h.pending_map.insert(req_id, tx);
      (h.relay.clone(), req_id, icode::encode(&WireTopoLog { req_id, cmd }), rx)
    };
    let h_drop = Rc::clone(host);
    let mut guard = DropGuard {
      on_drop: Some(move || { let mut h = h_drop.borrow_mut(); h.pending_map.remove(&req_id); h.key_req_map.retain(|_, v| *v != req_id); }),
    };
    let ticket = relay.propose_topo(payload).await.map_err(|e| Error::Server(format!("witness propose_topo failed: {e}")))?;
    let early_drop = {
      let mut h = host.borrow_mut();
      if let Some(reason) = h.early_drop_map.remove(&ticket.key) { Some(reason) }
      else { if h.pending_map.contains_key(&req_id) { h.key_req_map.insert(ticket.key, req_id); } None }
    };
    if let Some(reason) = early_drop { return Err(Error::Server(format!("witness topo proposal dropped: {reason:?}"))); }
    match select(stop.wait(), select(sleep(CONSENSUS_PROPOSE_TIMEOUT), reply_rx.recv())).await {
      Either::Left(()) => Err(Error::Server(String::from("witness topology stopped"))),
      Either::Right(Either::Left(())) => Err(Error::Server(String::from("witness topo commit timed out"))),
      Either::Right(Either::Right(Ok(res))) => { guard.on_drop = None; res }
      Either::Right(Either::Right(Err(_))) => { guard.on_drop = None; Err(Error::Server(String::from("witness commit reply dropped"))) }
    }
  }

  struct WitnessTopoRpcHandler { host: Rc<RefCell<WitnessTopoHost>>, stop: Shutdown }

  impl WitnessExtHandler<PlatDriver> for WitnessTopoRpcHandler {
    fn handles(&self, service_id: u32) -> bool { service_id == SVC_TOPO }

    fn handle<'a>(&'a self, ctx: CallCtx, first: RpcFrame, mut stream: PlainStream<PlatDriver>) -> RpcFuture<'a> {
      Box::pin(async move {
        match first.method_id {
          M_TOPO_SNAPSHOT => {
            let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_SNAPSHOT, ERR_TOPO_BAD_REQ, "bad snap req").await; };
            let payload = self.host.borrow().state.sync_since(req.0);
            write_topo_frame(&mut stream, M_TOPO_SNAPSHOT, encode_msg(&sync_payload_to_wire(Ok(payload)))?).await
          }
          M_TOPO_WAIT_UPDATE => {
            let Ok((min_ver, wait_ms)) = decode_msg::<WireSnapReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, ERR_TOPO_BAD_REQ, "bad wait req").await; };
            if self.host.borrow().fenced {
              return write_topo_frame(&mut stream, M_TOPO_WAIT_UPDATE, encode_msg(&sync_payload_to_wire(Err(Error::Server(String::from("witness fenced")))))?).await;
            }
            let wait_dur = Duration::from_millis(wait_ms.clamp(10, 10_000));
            let (reply_tx, reply_rx) = mpmc::one_async();
            let wid = match { self.host.borrow_mut().state.register_waiter(min_ver, reply_tx) } {
              Ok(Some(wid)) => wid,
              Ok(None) => {
                let res = reply_rx.try_recv().ok().unwrap_or_else(|| Ok(self.host.borrow().state.sync_since(min_ver)));
                return write_topo_frame(&mut stream, M_TOPO_WAIT_UPDATE, encode_msg(&sync_payload_to_wire(res))?).await;
              }
              Err(_) => return send_err(&mut stream, SVC_TOPO, M_TOPO_WAIT_UPDATE, ERR_TOPO_UNAVAILABLE, "too many topology waiters").await,
            };
            let h_drop = Rc::clone(&self.host);
            let mut guard = DropGuard { on_drop: Some(move || h_drop.borrow_mut().state.cancel_waiter(wid)) };
            let res = match select(select(self.stop.wait(), ctx.cancelled()), select(reply_rx.recv(), sleep(wait_dur))).await {
              Either::Left(Either::Right(())) => return Ok(()),
              Either::Left(Either::Left(())) => Err(Error::Server(String::from("witness topology stopped"))),
              Either::Right(Either::Left(Ok(r))) => { guard.on_drop = None; r }
              Either::Right(Either::Left(Err(_))) => { guard.on_drop = None; Err(Error::Server(String::from("waiter dropped"))) }
              Either::Right(Either::Right(())) => { guard.on_drop = None; let mut h = self.host.borrow_mut(); h.state.cancel_waiter(wid); Ok(h.state.sync_since(min_ver)) }
            };
            write_topo_frame(&mut stream, M_TOPO_WAIT_UPDATE, encode_msg(&sync_payload_to_wire(res))?).await
          }
          M_TOPO_ANNOUNCE => {
            let Ok((id, incarnation, loc, ep_bytes, roles, ready_roles, active, grant_li)) = decode_msg::<WireAnnounceReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, ERR_TOPO_BAD_REQ, "bad announce req").await; };
            if decode_wire_net(loc, &ep_bytes).is_err() { return send_err(&mut stream, SVC_TOPO, M_TOPO_ANNOUNCE, ERR_TOPO_BAD_REQ, "invalid announce net").await; }
            let cmd = WireTopoCmd::Announce { id, incarnation, loc, ep_bytes, roles, ready_roles, active, now_ms: now_ms(), grant_li };
            let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
              Ok(TopoMutOut::Snap(sc, snap)) => { if active { self.host.borrow_mut().record_heartbeat(id, incarnation); } Ok(TopoSyncPayload::Snapshot { ver: snap.ver.0, shard_count: sc, snap }) }
              Ok(_) => Err(Error::Server(String::from("unexpected announce commit out"))),
              Err(e) => Err(e),
            };
            write_topo_frame(&mut stream, M_TOPO_ANNOUNCE, encode_msg(&sync_payload_to_wire(sync))?).await
          }
          M_TOPO_HEARTBEAT => {
            let Ok((nid, inc)) = decode_msg::<WireHeartbeatReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_HEARTBEAT, ERR_TOPO_BAD_REQ, "bad heartbeat req").await; };
            let resp = self.host.borrow_mut().record_heartbeat(nid, inc);
            write_topo_frame(&mut stream, M_TOPO_HEARTBEAT, encode_msg(&resp)?).await
          }
          M_TOPO_ALLOC_INC => {
            let Ok((id, loc, ep_bytes, roles, ready_roles, active, req_ms)) = decode_msg::<WireAllocIncReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, ERR_TOPO_BAD_REQ, "bad alloc_inc req").await; };
            if decode_wire_net(loc, &ep_bytes).is_err() { return send_err(&mut stream, SVC_TOPO, M_TOPO_ALLOC_INC, ERR_TOPO_BAD_REQ, "invalid alloc_inc net").await; }
            let cmd = WireTopoCmd::AllocInc { id, loc, ep_bytes, roles, ready_roles, active, now_ms: req_ms.max(1) };
            let resp: WireAllocIncResp = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
              Ok(TopoMutOut::Inc(inc, ver, sc, snap)) => (true, inc, ver, sc, snap.encode(), String::new()),
              Ok(_) => (false, 0, 0, 0, Vec::new(), String::from("unexpected alloc_inc commit out")),
              Err(e) => (false, 0, 0, 0, Vec::new(), e.to_string()),
            };
            write_topo_frame(&mut stream, M_TOPO_ALLOC_INC, encode_msg(&resp)?).await
          }
          M_TOPO_UPDATE_ENDPOINTS => {
            let Ok((id, incarnation, ep_bytes, expected_ver, req_ms)) = decode_msg::<WireUpdateEndpointsReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_UPDATE_ENDPOINTS, ERR_TOPO_BAD_REQ, "bad update_endpoints req").await; };
            let cmd = WireTopoCmd::UpdateEndpoints { id, incarnation, ep_bytes, expected_ver, now_ms: req_ms.max(1) };
            let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
              Ok(_) => { let (ver, sc, snap) = self.host.borrow().state.snapshot(); Ok(TopoSyncPayload::Snapshot { ver, shard_count: sc, snap }) }
              Err(e) => Err(e),
            };
            write_topo_frame(&mut stream, M_TOPO_UPDATE_ENDPOINTS, encode_msg(&sync_payload_to_wire(sync))?).await
          }
          M_TOPO_LIFECYCLE | M_TOPO_SHARD_OP => {
            let cmd = if first.method_id == M_TOPO_SHARD_OP {
              let Ok((shard, owner, epoch, remove)) = decode_msg::<WireShardOpReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_SHARD_OP, ERR_TOPO_BAD_REQ, "bad shard op req").await; };
              if remove { WireTopoCmd::RemoveGrant { shard, owner } } else { WireTopoCmd::UpsertGrant { shard, owner, epoch } }
            } else {
              let Ok((op_kind, arg0, arg1, arg2, req_ms, shard_count)) = decode_msg::<WireLifecycleReq>(&first.payload) else { return send_err(&mut stream, SVC_TOPO, M_TOPO_LIFECYCLE, ERR_TOPO_BAD_REQ, "bad lifecycle req").await; };
              match op_kind {
                LIFECYCLE_BEGIN_DRAIN => WireTopoCmd::BeginDrain { id: arg0, incarnation: arg1, now_ms: req_ms.max(1) },
                LIFECYCLE_MARK_DOWN => WireTopoCmd::MarkDown { id: arg0, incarnation: arg1, now_ms: req_ms.max(1) },
                LIFECYCLE_UPSERT_GRANT => WireTopoCmd::UpsertGrant { shard: arg0, owner: arg1, epoch: arg2 },
                LIFECYCLE_REMOVE_GRANT => WireTopoCmd::RemoveGrant { shard: arg0, owner: arg1 },
                LIFECYCLE_SET_SHARD_COUNT => WireTopoCmd::SetShardCount { shard_count },
                _ => return send_err(&mut stream, SVC_TOPO, M_TOPO_LIFECYCLE, ERR_TOPO_BAD_REQ, "unknown lifecycle op").await,
              }
            };
            let sync = match propose_topo_cmd(&self.host, cmd, &self.stop).await {
              Ok(_) => { let (ver, sc, snap) = self.host.borrow().state.snapshot(); Ok(TopoSyncPayload::Snapshot { ver, shard_count: sc, snap }) }
              Err(e) => Err(e),
            };
            write_topo_frame(&mut stream, first.method_id, encode_msg(&sync_payload_to_wire(sync))?).await
          }
          _ => send_err(&mut stream, SVC_TOPO, first.method_id, 404, "unknown topo method").await,
        }
      })
    }
  }

  async fn revoke_down_leases(host: &Rc<RefCell<WitnessTopoHost>>, nid: NodeId, shards: Vec<(u64, u64)>, stop: &Shutdown) {
    if shards.is_empty() { return; }
    let relay = host.borrow().relay.clone();
    let mut max_ttl_ms = 0_u64;
    for &(sid, old_ep) in &shards {
      if let LeaseRpcResp::View(Some(lv)) = relay.call_lease(WitnessLeaseOp::View { shard: sid, sync: true }).await && lv.owner == Some(nid.0) && lv.epoch <= old_ep {
        max_ttl_ms = max_ttl_ms.max(lv.ttl_ms);
      }
    }
    if max_ttl_ms == 0 || matches!(select(stop.wait(), sleep(Duration::from_millis(max_ttl_ms))).await, Either::Left(())) { return; }
    for (sid, old_ep) in shards {
      if let LeaseRpcResp::View(Some(lv)) = relay.call_lease(WitnessLeaseOp::View { shard: sid, sync: true }).await && lv.owner == Some(nid.0) && lv.epoch <= old_ep {
        let _ = relay.call_lease(WitnessLeaseOp::Revoke { shard: sid, owner: nid.0, epoch: lv.epoch, seq: lv.seq }).await;
      }
    }
  }

  pub(super) fn boot_witness_topo_impl(cfg: &DaemonCfg, _roles: ResolvedRoles, node_id: u32, relay: &WitnessRelayMesh, stop: &Shutdown) -> Result<ListenerHandle> {
    let hb_wake = Rc::new(Notify::new());
    let host = Rc::new(RefCell::new(WitnessTopoHost {
      node_id, state: TopoState::new(cfg.node.shard_count.unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT).max(1)), relay: relay.clone(),
      next_req_seq: 1, pending_map: HashMap::new(), key_req_map: HashMap::new(), early_drop_map: HashMap::new(),
      fenced: false, committed_slot: None, hb_map: HashMap::new(), inflight_down_map: HashMap::new(), hb_wake: Rc::clone(&hb_wake),
    }));
    let (rpc, snap_host, apply_host) = (Rc::new(WitnessTopoRpcHandler { host: Rc::clone(&host), stop: stop.clone() }), Rc::clone(&host), Rc::clone(&host));
    relay.register_topo_handlers(rpc, Rc::new(move || snap_host.borrow().encode_snapshot()), Rc::new(move |ev| apply_host.borrow_mut().apply_sync_event(ev)));
    let (sweep_host, sweep_stop, sweep_wake) = (Rc::clone(&host), stop.clone(), Rc::clone(&hb_wake));
    let sweep_h = try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        let hit = if sweep_host.borrow().hb_map.is_empty() { select(sweep_stop.wait(), sweep_wake.notified()).await } else { select(sweep_stop.wait(), sleep(HEARTBEAT_SWEEP_INTERVAL)).await };
        if matches!(hit, Either::Left(())) { break; }
        for (nid, inc) in collect_expired_heartbeats(&sweep_host) {
          let (h_ref, s_ref) = (Rc::clone(&sweep_host), sweep_stop.clone());
          let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let shards: Vec<(u64, u64)> = h_ref.borrow().state.view.snapshot().shard_override_li.iter().filter(|(_, ov, _)| ov.owner == nid).map(|(sid, ov, _)| (sid.0, ov.epoch.0)).collect();
            let res = propose_topo_cmd(&h_ref, WireTopoCmd::MarkDown { id: nid.0, incarnation: inc, now_ms: now_ms() }, &s_ref).await;
            {
              let mut h = h_ref.borrow_mut();
              if h.inflight_down_map.get(&nid).copied() == Some(inc) { h.inflight_down_map.remove(&nid); }
              if res.is_ok() || h.state.view.member(nid).is_none_or(|m| m.incarnation != inc || m.state == MemberState::Down) { h.hb_map.remove(&nid); }
            }
            if res.is_ok() { revoke_down_leases(&h_ref, nid, shards, &s_ref).await; }
          });
        }
      }
      Ok::<(), Error>(())
    }).map_err(|err| Error::Server(format!("failed to spawn witness hb sweep: {err}")))?;
    let loop_stop = stop.clone();
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop_stop.wait().await; hb_wake.notify_one(); let _ = sweep_h.await;
      let mut h = host.borrow_mut();
      h.key_req_map.clear(); h.early_drop_map.clear(); h.hb_map.clear(); h.inflight_down_map.clear();
      for (_, tx) in h.pending_map.drain() { let _ = tx.try_send(Err(Error::Server(String::from("witness topology stopped")))); }
      h.state.clear_waiters("witness topology stopped"); Ok(())
    }).map_err(|err| Error::Server(format!("failed to spawn witness topo cleanup: {err}")))
  }
}

/// Boots consensus-ordered topology hosting on `WitnessNode` (`peer_listen + 2`) on Core 0.
#[cfg(feature = "role-consensus")]
pub(super) fn boot_witness_topo(cfg: &DaemonCfg, roles: ResolvedRoles, node_id: u32, relay: &WitnessRelayMesh, stop: &Shutdown) -> Result<ListenerHandle> {
  witness_topo::boot_witness_topo_impl(cfg, roles, node_id, relay, stop)
}
