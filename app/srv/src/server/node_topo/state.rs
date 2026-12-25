//! In-memory topology view state machine and delta/snapshot builder (`TopoState`).

use core::result::Result as CoreResult;
use std::mem;

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoSnapshot, TopoView,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use hio_chan::{MAsyncTx, mpmc};
use ihash::{HashMap, HashMapExt};

use super::{
  MAX_TOPO_WAITERS, MAX_WIRE_DELTA_BYTES, MemberUpdate, TopoSyncPayload, WireShardGrant,
};
use crate::error::{Error, Result};

#[derive(Clone)]
pub(super) enum TopoMut {
  SetShardCount(u32),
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
}

pub(super) type SyncWaiterReply = MAsyncTx<mpmc::One<Result<TopoSyncPayload>>>;
pub(super) type MutReply = MAsyncTx<mpmc::One<Result<TopoMutOut>>>;
pub(super) type OwnedShardsReply = MAsyncTx<mpmc::One<(u32, Vec<u64>)>>;
pub(super) type RegWaiterOut = CoreResult<Option<u64>, SyncWaiterReply>;
pub(super) type SnapTuple = (u64, u32, TopoSnapshot);
pub(super) type ShardOwnerOpt = Option<(NodeId, Option<Epoch>)>;

pub(super) struct WaiterEntry {
  pub(super) id: u64,
  pub(super) min_ver: u64,
  pub(super) reply: SyncWaiterReply,
}

pub(super) struct TopoState {
  pub(super) shard_count: u32,
  pub(super) view: TopoView,
  pub(super) incarnation_hwm_map: HashMap<NodeId, u64>,
  waiter_li: Vec<WaiterEntry>,
  next_waiter_id: u64,
}

impl TopoState {
  pub(super) fn new(shard_count: u32) -> Self {
    Self {
      shard_count: shard_count.max(1),
      view: TopoView::default(),
      incarnation_hwm_map: HashMap::new(),
      waiter_li: Vec::new(),
      next_waiter_id: 1,
    }
  }

  fn wake_waiters(&mut self) {
    let cur_ver = self.view.ver().0;
    for w in mem::take(&mut self.waiter_li) {
      if w.reply.is_closed() {
        continue;
      }
      if cur_ver > w.min_ver {
        let _ = w.reply.try_send(Ok(self.sync_since(w.min_ver)));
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

  fn rejoin_member(&mut self, u: &MemberUpdate, now: DeadlineMs) -> Result<()> {
    if let Some(ex) = self.view.member(u.id)
      && ex.state != MemberState::Down
    {
      self
        .view
        .mark_down(u.id, ex.incarnation, now)
        .map_err(|e| Error::Server(e.to_string()))?;
    }
    self
      .view
      .join_member_in_locality(
        u.id,
        u.incarnation,
        (u.locality, u.endpoint_li.clone()),
        u.roles,
        now,
      )
      .map_err(|e| Error::Server(e.to_string()))?;
    if u.active {
      self
        .view
        .activate_member(u.id, u.incarnation, u.ready_roles, now)
        .map_err(|e| Error::Server(e.to_string()))?;
    }
    self.incarnation_hwm_map.insert(u.id, u.incarnation);
    Ok(())
  }

  fn clear_member_shard_overrides(&mut self, id: NodeId) -> Result<()> {
    let clear_li: Vec<ShardId> = (0..u64::from(self.shard_count))
      .map(ShardId::new)
      .filter(|&s| {
        self
          .view
          .match_shard_override(s, DeadlineMs(0))
          .is_some_and(|(o, _)| o == id)
      })
      .collect();
    for s in clear_li {
      let v = self.view.ver();
      self
        .view
        .clear_shard_override(s, v)
        .map_err(|e| Error::Server(e.to_string()))?;
    }
    Ok(())
  }

  fn validate_announce(&self, u: &MemberUpdate, grant_li: &[WireShardGrant]) -> Result<()> {
    if u.endpoint_li.validate().is_err() || u.incarnation == 0 || !u.roles.contains(u.ready_roles) {
      return Err(Error::Invalid(String::from(
        "invalid member announce fields",
      )));
    }
    if u.active && u.ready_roles != u.roles {
      return Err(Error::Invalid(String::from(
        "active member announce must have ready_roles == roles",
      )));
    }
    if u.incarnation
      < self
        .incarnation_hwm_map
        .get(&u.id)
        .copied()
        .unwrap_or(0)
        .max(self.view.member(u.id).map_or(0, |m| m.incarnation))
    {
      return Err(Error::Invalid(format!(
        "stale member incarnation {} for node {}",
        u.incarnation, u.id.0
      )));
    }
    for g in grant_li {
      if g.owner != u.id.0 {
        return Err(Error::Invalid(format!(
          "announce shard {} owner {} != member {}",
          g.shard_id, g.owner, u.id.0
        )));
      }
      if self
        .view
        .shard_max_epoch(ShardId::new(g.shard_id))
        .is_some_and(|cur| Epoch::new(g.epoch) <= cur)
      {
        return Err(Error::Invalid(format!(
          "stale grant epoch {} for shard {}",
          g.epoch, g.shard_id
        )));
      }
      if let Some((cur, _)) = self
        .view
        .match_shard_override(ShardId::new(g.shard_id), DeadlineMs(0))
        && cur != u.id
      {
        return Err(Error::Invalid(format!(
          "announce shard {} currently owned by {}",
          g.shard_id, cur.0
        )));
      }
    }
    Ok(())
  }

  pub(super) fn exec(&mut self, cmd: TopoMut) -> Result<TopoMutOut> {
    match cmd {
      TopoMut::SetShardCount(sc) => {
        let ch = sc > 0 && self.shard_count != sc;
        if ch {
          self.shard_count = sc;
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(ch))
      }
      TopoMut::AllocInc {
        id,
        locality,
        endpoint_li,
        roles,
        ready_roles,
        active,
        now,
      } => {
        if endpoint_li.validate().is_err() || !roles.contains(ready_roles) {
          return Err(Error::Invalid(String::from(
            "invalid allocate_incarnation args",
          )));
        }
        let next_inc = self
          .incarnation_hwm_map
          .get(&id)
          .copied()
          .unwrap_or(0)
          .max(self.view.member(id).map_or(0, |m| m.incarnation))
          .saturating_add(1)
          .max(1);
        let u = MemberUpdate {
          id,
          incarnation: next_inc,
          locality,
          endpoint_li,
          roles,
          ready_roles,
          active,
        };
        self.rejoin_member(&u, DeadlineMs::new(now))?;
        self.wake_waiters();
        let (ver, sc, snap) = self.snapshot();
        Ok(TopoMutOut::Inc(next_inc, ver, sc, snap))
      }
      TopoMut::Announce {
        update: u,
        grant_li,
        shard_count,
        now,
      } => {
        self.validate_announce(&u, &grant_li)?;
        let ts = DeadlineMs::new(now);
        let mut changed = shard_count > 0 && self.shard_count != shard_count;
        if changed {
          self.shard_count = shard_count;
        }
        match self.view.member(u.id).cloned() {
          None => {
            self.rejoin_member(&u, ts)?;
            changed = true;
          }
          Some(ex) if u.incarnation > ex.incarnation => {
            self.rejoin_member(&u, ts)?;
            changed = true;
          }
          Some(ex) => {
            if u.active && (ex.state == MemberState::Joining || ex.ready_roles != u.ready_roles) {
              self
                .view
                .activate_member(u.id, u.incarnation, u.ready_roles, ts)
                .map_err(|e| Error::Server(e.to_string()))?;
              changed = true;
            } else if !u.active && ex.state == MemberState::Active {
              self
                .view
                .begin_drain(u.id, u.incarnation, ts)
                .map_err(|e| Error::Server(e.to_string()))?;
              if grant_li.is_empty() {
                self.clear_member_shard_overrides(u.id)?;
              }
              changed = true;
            }
          }
        }
        for g in grant_li {
          let ver = self.view.ver();
          let ov = OwnerOverride {
            owner: NodeId::new(g.owner),
            epoch: Epoch::new(g.epoch),
            expire_ms: None,
            reason: OverrideReason::Failover,
          };
          self
            .view
            .set_shard_override_at_ver(ShardId::new(g.shard_id), ov, ver)
            .map_err(|e| Error::Server(e.to_string()))?;
          changed = true;
        }
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Snap(self.shard_count, self.view.snapshot()))
      }
      TopoMut::UpdateEndpoints {
        id,
        incarnation,
        endpoint_li,
        expected_ver,
        now,
      } => {
        let changed = self
          .view
          .update_endpoints(
            id,
            incarnation,
            endpoint_li,
            expected_ver,
            DeadlineMs::new(now),
          )
          .map_err(|e| Error::Server(e.to_string()))?
          .is_some();
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::UpsertGrant {
        shard,
        owner,
        epoch,
      } => {
        if self
          .view
          .shard_max_epoch(shard)
          .is_some_and(|cur| epoch <= cur)
        {
          return Ok(TopoMutOut::Changed(false));
        }
        let ver = self.view.ver();
        self
          .view
          .set_shard_override_at_ver(
            shard,
            OwnerOverride {
              owner,
              epoch,
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
            ver,
          )
          .map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::RemoveGrant { shard, owner } => {
        if self
          .view
          .match_shard_override(shard, DeadlineMs(0))
          .is_none_or(|(cur, _)| cur != owner)
        {
          return Ok(TopoMutOut::Changed(false));
        }
        let ver = self.view.ver();
        self
          .view
          .clear_shard_override(shard, ver)
          .map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::BeginDrain {
        id,
        incarnation,
        now,
      } => {
        self
          .view
          .begin_drain(id, incarnation, DeadlineMs::new(now))
          .map_err(|e| Error::Server(e.to_string()))?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MarkDown {
        id,
        incarnation,
        now,
      } => {
        let Some(ex) = self.view.member(id) else {
          return Ok(TopoMutOut::Changed(false));
        };
        if ex.incarnation != incarnation {
          return Err(Error::Invalid(format!(
            "stale incarnation {incarnation} != {}",
            ex.incarnation
          )));
        }
        if ex.state == MemberState::Down {
          return Ok(TopoMutOut::Changed(false));
        }
        self
          .view
          .mark_down(id, incarnation, DeadlineMs::new(now))
          .map_err(|e| Error::Server(e.to_string()))?;
        self.clear_member_shard_overrides(id)?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MergeSnapshot { shard_count, snap } => {
        let mut changed = shard_count > 0 && self.shard_count != shard_count;
        if changed {
          self.shard_count = shard_count;
        }
        if snap.ver > self.view.ver()
          && self
            .view
            .install_snapshot(&snap)
            .map_err(|e| Error::Server(e.to_string()))?
        {
          for m in &snap.member_li {
            if m.incarnation > self.incarnation_hwm_map.get(&m.id).copied().unwrap_or(0) {
              self.incarnation_hwm_map.insert(m.id, m.incarnation);
            }
          }
          changed = true;
        }
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::ApplyOps(op_li) => {
        if op_li.is_empty() {
          return Ok(TopoMutOut::Changed(false));
        }
        let next_ver = TopoVer(self.view.ver().0.saturating_add(1));
        for op in &op_li {
          if let TopoOp::UpsertMember {
            id, incarnation, ..
          } = op
            && *incarnation > self.incarnation_hwm_map.get(id).copied().unwrap_or(0)
          {
            self.incarnation_hwm_map.insert(*id, *incarnation);
          }
        }
        let out = self
          .view
          .apply_ordered(TopoDelta {
            ver: next_ver,
            op_li,
          })
          .map_err(|e| Error::Server(e.to_string()))?;
        let changed = matches!(out, ApplyOutcome::Applied(ref li) if !li.is_empty());
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
    }
  }

  pub(super) fn snapshot(&self) -> (u64, u32, TopoSnapshot) {
    (self.view.ver().0, self.shard_count, self.view.snapshot())
  }

  pub(super) fn sync_since(&self, min_ver: u64) -> TopoSyncPayload {
    let cur_ver = self.view.ver().0;
    if min_ver == 0 {
      return TopoSyncPayload::Snapshot {
        ver: cur_ver,
        shard_count: self.shard_count,
        snap: self.view.snapshot(),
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
      && delta_li.iter().map(|d| d.encode().len()).sum::<usize>() <= MAX_WIRE_DELTA_BYTES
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
      snap: self.view.snapshot(),
    }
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
