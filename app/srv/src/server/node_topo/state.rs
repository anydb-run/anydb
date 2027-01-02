//! In-memory topology view state machine and delta/snapshot builder (`TopoState`).

use icode::Buffer;
#[path = "state/exec.rs"]
mod exec;

use core::result::Result as CoreResult;
use std::mem;

use anydb_cluster_topo::{TopoDelta, TopoOp, TopoSnapshot, TopoView};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use hio_chan::{MAsyncTx, mpmc};
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "role-consensus")]
use super::drain_batch::WireDrainBatchResp;
use super::{
  MAX_TOPO_WAITERS, MAX_WIRE_DELTA_BYTES, MemberUpdate, TopoSyncPayload, WireShardGrant,
};
use crate::error::{Error, Result};

#[derive(Clone)]
pub(super) enum TopoMut {
  SetShardCount(u32),
  InitFormat {
    shard_count: u32,
    route_alg_ver: u16,
  },
  AllocInc {
    id: NodeId,
    locality: anydb_spi_type::Locality,
    endpoint_li: anydb_spi_type::NodeEndpointSet,
    roles: NodeRoleMask,
    ready_roles: NodeRoleMask,
    active: bool,
    now: u64,
  },
  Announce {
    update: MemberUpdate,
    grant_li: Vec<WireShardGrant>,
    shard_count: u32,
    now: u64,
  },
  UpdateEndpoints {
    id: NodeId,
    incarnation: u64,
    endpoint_li: anydb_spi_type::NodeEndpointSet,
    expected_ver: TopoVer,
    now: u64,
  },
  UpsertGrant {
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
  },
  RemoveGrant {
    shard: ShardId,
    owner: NodeId,
    epoch: Option<Epoch>,
  },
  RedirectGrant {
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    target_owner: Option<NodeId>,
  },
  BeginDrain {
    id: NodeId,
    incarnation: u64,
    now: u64,
  },
  MarkDown {
    id: NodeId,
    incarnation: u64,
    now: u64,
  },
  MergeSnapshot {
    shard_count: u32,
    snap: Box<TopoSnapshot>,
  },
  ApplyOps(Vec<TopoOp>),
}

pub(super) enum TopoMutOut {
  Inc(u64, u64, u32, TopoSnapshot),
  Snap(u32, TopoSnapshot),
  Changed(bool),
  #[cfg(feature = "role-consensus")]
  DrainBatch(WireDrainBatchResp),
}

pub(super) type SyncWaiterReply = MAsyncTx<mpmc::One<Result<TopoSyncPayload>>>;
pub(super) type MutReply = MAsyncTx<mpmc::One<Result<TopoMutOut>>>;
pub(super) type OwnedShardsReply = MAsyncTx<mpmc::One<(u32, Vec<u64>)>>;
pub(super) type RegWaiterOut = CoreResult<Option<u64>, SyncWaiterReply>;
pub(super) type SnapTuple = (u64, u32, TopoSnapshot);
pub(super) type ShardOwnerOpt = Option<(NodeId, Option<Epoch>)>;

fn invalid(msg: String) -> Error {
  Error::Invalid(msg)
}

/// Wraps a topology view error as a server error.
fn srv(err: impl ToString) -> Error {
  Error::Server(err.to_string())
}

/// Picks an explicit or deterministic healthy active `DATA` successor other than `drained_owner`.
pub(in crate::server) fn select_drain_successor_from_members(
  shard: ShardId,
  drained_owner: NodeId,
  explicit: Option<NodeId>,
  ring_owner: Option<NodeId>,
  member_li: &[MemberInfo],
) -> Result<NodeId> {
  if let Some(target) = explicit {
    if target.0 == 0 || target == drained_owner {
      return Err(invalid(format!(
        "shard {} drain target owner {} must be non-zero and differ from drained owner {}",
        shard.0, target.0, drained_owner.0
      )));
    }
    if member_li
      .iter()
      .any(|m| m.id == target && m.is_role_routable(NodeRoleMask::DATA))
    {
      return Ok(target);
    }
    return Err(invalid(format!(
      "shard {} drain target owner {} is not an active DATA member",
      shard.0, target.0
    )));
  }
  let mut peers: Vec<NodeId> = member_li
    .iter()
    .filter(|m| m.id != drained_owner && m.is_role_routable(NodeRoleMask::DATA))
    .map(|m| m.id)
    .collect();
  peers.sort_unstable();
  if peers.is_empty() {
    return Err(invalid(format!(
      "shard {} drain rejected: no healthy DATA peer available",
      shard.0
    )));
  }
  if let Some(ro) = ring_owner
    && peers.contains(&ro)
  {
    return Ok(ro);
  }
  let peer_cnt =
    u64::try_from(peers.len()).map_err(|_| invalid(String::from("peer list exceeds u64::MAX")))?;
  let idx = usize::try_from(shard.0 % peer_cnt)
    .map_err(|_| invalid(String::from("peer index exceeds usize::MAX")))?;
  Ok(peers[idx])
}

pub(super) struct WaiterEntry {
  pub(super) id: u64,
  pub(super) min_ver: u64,
  pub(super) reply: SyncWaiterReply,
}

pub(super) struct TopoState {
  pub(super) shard_count: u32,
  pub(super) route_alg_ver: u16,
  pub(super) format_committed: bool,
  pub(super) view: TopoView,
  pub(super) incarnation_hwm_map: HashMap<NodeId, u64>,
  pub(super) retired_grant_map: HashMap<ShardId, (NodeId, Epoch)>,
  shard_override_owner_map: HashMap<ShardId, NodeId>,
  waiter_li: Vec<WaiterEntry>,
  next_waiter_id: u64,
}

impl TopoState {
  pub(super) fn new(shard_count: u32) -> Self {
    Self {
      shard_count: shard_count.max(1),
      route_alg_ver: super::ROUTE_ALG_MEMENTO_V1,
      format_committed: false,
      view: TopoView::default(),
      incarnation_hwm_map: HashMap::new(),
      retired_grant_map: HashMap::new(),
      shard_override_owner_map: HashMap::new(),
      waiter_li: Vec::new(),
      next_waiter_id: 1,
    }
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn retired_grant_entries(&self) -> Vec<(u64, u64, u64)> {
    self
      .retired_grant_map
      .iter()
      .map(|(&shard, &(owner, epoch))| (shard.0, owner.0, epoch.0))
      .collect()
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn retired_grants_for(&self, owner: NodeId) -> Vec<(u64, u64)> {
    self
      .retired_grant_map
      .iter()
      .filter_map(|(&shard, &(grant_owner, epoch))| {
        (grant_owner == owner).then_some((shard.0, epoch.0))
      })
      .collect()
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn owned_grants_for(&self, owner: NodeId) -> Vec<(u64, u64)> {
    self
      .shard_override_owner_map
      .iter()
      .filter_map(|(&shard, &grant_owner)| {
        if grant_owner != owner {
          return None;
        }
        let (cur_owner, epoch) = self.view.match_shard_override(shard, DeadlineMs(0))?;
        (cur_owner == owner).then_some((shard.0, epoch.0))
      })
      .collect()
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn retire_grant(&mut self, shard: ShardId, owner: NodeId, epoch: Epoch) {
    if self
      .view
      .shard_max_epoch(shard)
      .is_some_and(|cur| cur >= epoch)
    {
      return;
    }
    if self
      .retired_grant_map
      .get(&shard)
      .is_none_or(|&(_, prev)| epoch > prev)
    {
      self.retired_grant_map.insert(shard, (owner, epoch));
    }
  }

  fn prune_retired_for(&mut self, shard: ShardId) {
    if let Some(&(_, ep)) = self.retired_grant_map.get(&shard)
      && self
        .view
        .shard_max_epoch(shard)
        .is_some_and(|cur| cur >= ep)
    {
      self.retired_grant_map.remove(&shard);
    }
  }

  fn prune_all_retired(&mut self) {
    self
      .retired_grant_map
      .retain(|&shard, &mut (_, ep)| self.view.shard_max_epoch(shard).is_none_or(|cur| cur < ep));
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn install_witness_snapshot(
    &mut self,
    shard_count: u32,
    snap: TopoSnapshot,
    hwm_li: impl IntoIterator<Item = (u64, u64)>,
    retired_li: &[(u64, u64, u64)],
  ) -> Result<()> {
    let installed = snap.ver >= self.view.ver();
    self.exec(TopoMut::MergeSnapshot {
      shard_count,
      snap: Box::new(snap),
    })?;
    for (nid, hwm) in hwm_li {
      let slot = self.incarnation_hwm_map.entry(NodeId(nid)).or_insert(0);
      *slot = (*slot).max(hwm);
    }
    if installed {
      self.retired_grant_map.clear();
      for &(s, o, ep) in retired_li {
        self.retire_grant(ShardId(s), NodeId(o), Epoch(ep));
      }
    }
    Ok(())
  }

  pub(super) fn wake_waiters(&mut self) {
    if self.waiter_li.is_empty() {
      return;
    }
    let cur_ver = self.view.ver().0;
    let mut enc_buf = Buffer::new();
    let mut delta_lens: HashMap<u64, usize> = HashMap::new();
    let mut snap_cache = None;
    let mut by_min_ver: HashMap<u64, TopoSyncPayload> = HashMap::new();
    for w in mem::take(&mut self.waiter_li) {
      if w.reply.is_closed() {
        continue;
      }
      if cur_ver > w.min_ver {
        let payload = by_min_ver
          .entry(w.min_ver)
          .or_insert_with(|| {
            self.sync_since_cached(w.min_ver, &mut enc_buf, &mut delta_lens, &mut snap_cache)
          })
          .clone();
        let _ = w.reply.try_send(Ok(payload));
      } else {
        self.waiter_li.push(w);
      }
    }
  }

  pub(super) fn sweep_closed_waiters(&mut self) -> usize {
    self.waiter_li.retain(|w| !w.reply.is_closed());
    self.waiter_li.len()
  }

  pub(super) fn register_waiter(&mut self, min_ver: u64, reply: SyncWaiterReply) -> RegWaiterOut {
    if self.view.ver().0 > min_ver {
      let _ = reply.try_send(Ok(self.sync_since(min_ver)));
      return Ok(None);
    }
    if self.sweep_closed_waiters() >= MAX_TOPO_WAITERS {
      return Err(reply);
    }
    let id = self.next_waiter_id;
    self.next_waiter_id = id.saturating_add(1).max(1);
    self.waiter_li.push(WaiterEntry { id, min_ver, reply });
    Ok(Some(id))
  }

  pub(super) fn cancel_waiter(&mut self, waiter_id: u64) {
    self
      .waiter_li
      .retain(|w| w.id != waiter_id && !w.reply.is_closed());
  }

  pub(super) fn clear_waiters(&mut self, err_msg: &str) {
    for w in self.waiter_li.drain(..) {
      let _ = w.reply.try_send(Err(Error::Server(err_msg.to_owned())));
    }
  }

  pub(super) fn snapshot(&self) -> (u64, u32, TopoSnapshot) {
    (self.view.ver().0, self.shard_count, self.view.snapshot())
  }

  fn sync_since_cached(
    &self,
    min_ver: u64,
    enc_buf: &mut icode::Buffer,
    delta_lens: &mut HashMap<u64, usize>,
    snap_cache: &mut Option<TopoSnapshot>,
  ) -> TopoSyncPayload {
    let cur_ver = self.view.ver().0;
    if min_ver == 0 {
      return TopoSyncPayload::Snapshot {
        ver: cur_ver,
        shard_count: self.shard_count,
        snap: snap_cache
          .get_or_insert_with(|| self.view.snapshot())
          .clone(),
      };
    }
    if cur_ver <= min_ver {
      return TopoSyncPayload::Unchanged {
        ver: cur_ver,
        shard_count: self.shard_count,
      };
    }
    if let Some(delta_li) = self.view.deltas_since(TopoVer(min_ver))
      && !delta_li.is_empty()
      && deltas_fit_wire_budget(&delta_li, enc_buf, delta_lens)
    {
      return TopoSyncPayload::Deltas {
        ver: cur_ver,
        shard_count: self.shard_count,
        delta_li,
      };
    }
    TopoSyncPayload::Snapshot {
      ver: cur_ver,
      shard_count: self.shard_count,
      snap: snap_cache
        .get_or_insert_with(|| self.view.snapshot())
        .clone(),
    }
  }

  pub(super) fn sync_since(&self, min_ver: u64) -> TopoSyncPayload {
    let mut enc_buf = Buffer::new();
    let mut delta_lens = HashMap::new();
    let mut snap_cache = None;
    self.sync_since_cached(min_ver, &mut enc_buf, &mut delta_lens, &mut snap_cache)
  }

  #[cfg(any(feature = "role-consensus", feature = "role-kv"))]
  pub(super) fn shard_owner(&self, shard: ShardId) -> Option<(NodeId, Option<Epoch>)> {
    if let Some((owner, epoch)) = self.view.match_shard_override(shard, DeadlineMs(0)) {
      return Some((owner, Some(epoch)));
    }
    Some((
      NodeId(
        self
          .view
          .ring()?
          .route_shard(memento_hash::ShardId(shard.0))
          .0,
      ),
      None,
    ))
  }

  #[cfg(not(any(feature = "role-consensus", feature = "role-kv")))]
  pub(super) fn shard_owner(&self, shard: ShardId) -> Option<(NodeId, Option<Epoch>)> {
    self
      .view
      .match_shard_override(shard, DeadlineMs(0))
      .map(|(o, e)| (o, Some(e)))
  }

  #[cfg(feature = "role-consensus")]
  pub(super) fn compact_tombstones(&mut self, up_to: TopoVer) -> usize {
    self.view.compact_tombstones(up_to)
  }

  pub(super) fn has_gc_work(&self) -> bool {
    !self.shard_override_owner_map.is_empty()
      || self.view.prefix_override_iter().next().is_some()
      || self.view.shard_tombstone_len() > 0
      || self.view.prefix_tombstone_len() > 0
  }

  pub(super) fn gc_expired_and_prune(&mut self, now: DeadlineMs) -> usize {
    let evicted = self.view.gc_expired(now);
    if evicted > 0 {
      self.shard_override_owner_map.retain(|&shard, _| {
        self
          .view
          .match_shard_override(shard, DeadlineMs(0))
          .is_some()
      });
    }
    evicted
  }

  pub(super) fn owned_shards_for(&self, id: NodeId) -> (u32, Vec<u64>) {
    let out_li = (0..u64::from(self.shard_count))
      .filter(|&s| {
        self
          .shard_owner(ShardId::new(s))
          .is_some_and(|(o, _)| o == id)
      })
      .collect();
    (self.shard_count, out_li)
  }
}

fn deltas_fit_wire_budget(
  delta_li: &[TopoDelta],
  enc_buf: &mut icode::Buffer,
  delta_lens: &mut HashMap<u64, usize>,
) -> bool {
  let mut total_bytes = 0_usize;
  for delta in delta_li {
    let len = *delta_lens
      .entry(delta.ver.0)
      .or_insert_with(|| enc_buf.encode(&delta.to_wire()).len());
    total_bytes = total_bytes.saturating_add(len);
    if total_bytes > MAX_WIRE_DELTA_BYTES {
      return false;
    }
  }
  true
}
