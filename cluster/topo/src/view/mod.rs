//! In-memory topology view with contiguous commit-order replay, incremental ring, and snapshots.

mod override_ops;
mod spi;
mod sync;

use std::{
  cell::OnceCell,
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_spi_cluster::{ClusterTopo, MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NodeEndpointSet, NodeId, ShardId, TopoVer};
use byte_ancestor::PrefixIndex;
use ihash::{HashMap, HashMapExt};
use memento_hash::NodeRing;

pub use spi::map_topo_err;

use crate::{
  error::{TopoErr, TopoResult},
  types::{OwnerOverride, TopoDelta, TopoOp},
};

/// Default number of recent [`TopoDelta`] records retained for incremental catch-up.
pub const DEFAULT_MAX_DELTA_LOG: usize = 1024;
/// Maximum byte size accepted for a single delta or delta batch.
pub const MAX_DELTA_BATCH_BYTES: usize = 4 * 1024 * 1024;

#[inline]
fn op_byte_len(op: &TopoOp) -> usize {
  match op {
    TopoOp::UpsertMember { endpoint_li, .. } => 64 + endpoint_li.len() * 32,
    TopoOp::SetShardOverride { .. } => 48,
    TopoOp::ClearShardOverride { .. } => 16,
    TopoOp::SetPrefixOverride { prefix, .. } => 56 + prefix.len(),
    TopoOp::ClearPrefixOverride { prefix } => 16 + prefix.len(),
  }
}

#[inline]
fn delta_byte_len(delta: &TopoDelta) -> usize {
  delta
    .op_li
    .iter()
    .fold(16_usize, |acc, op| acc.saturating_add(op_byte_len(op)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShardOverrideRecord {
  pub(crate) entry: OwnerOverride,
  pub(crate) ver: TopoVer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PrefixOverrideRecord {
  pub(crate) target_shard: ShardId,
  pub(crate) entry: OwnerOverride,
  pub(crate) ver: TopoVer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TombstoneRecord {
  pub(crate) epoch: Epoch,
  pub(crate) ver: TopoVer,
}

/// Result of submitting one [`TopoDelta`] to [`TopoView::apply_ordered`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
  /// One or more contiguous deltas were applied in commit order.
  Applied(Vec<TopoDelta>),
  /// Delta version is already applied or at/below `tombstone_gc_ver`.
  IgnoredStale,
  /// Future delta was buffered until missing versions arrive or snapshot replaces state.
  BufferedGap {
    /// First missing topology version required to resume contiguous replay.
    missing_from: TopoVer,
    /// Last missing topology version immediately before the buffered delta.
    missing_to: TopoVer,
  },
}

/// Result of synchronizing a [`TopoView`] from an authoritative peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpOutcome {
  /// Local view already matches the peer commit version and watermark.
  UpToDate,
  /// Caught up incrementally by replaying contiguous deltas.
  AppliedDeltas(usize),
  /// Installed a full [`crate::TopoSnapshot`] because deltas fell outside the retention window.
  InstalledSnapshot {
    /// Snapshot commit version installed.
    ver: TopoVer,
  },
}

#[inline]
fn to_ring_node(id: NodeId) -> memento_hash::NodeId {
  memento_hash::NodeId(id.0)
}

#[inline]
pub(crate) const fn is_ring_eligible(member: &MemberInfo) -> bool {
  member.is_role_routable(NodeRoleMask::DATA)
}

/// Cluster membership, incremental [`NodeRing`], and override view maintained on every node.
#[derive(Debug, Clone)]
pub struct TopoView {
  ver: TopoVer,
  tombstone_gc_ver: TopoVer,
  ring: Option<NodeRing>,
  member_map: HashMap<NodeId, MemberInfo>,
  shard_override: HashMap<ShardId, ShardOverrideRecord>,
  shard_tombstone: HashMap<ShardId, TombstoneRecord>,
  prefix_override: BTreeMap<Vec<u8>, PrefixOverrideRecord>,
  prefix_index: OnceCell<PrefixIndex<(ShardId, OwnerOverride)>>,
  prefix_tombstone: BTreeMap<Vec<u8>, TombstoneRecord>,
  shard_max_epoch: HashMap<ShardId, Epoch>,
  // Ephemeral unverified failover hints; never exported in snapshots or deltas.
  shard_hint: HashMap<ShardId, OwnerOverride>,
  delta_log: VecDeque<TopoDelta>,
  pending_deltas: BTreeMap<TopoVer, TopoDelta>,
  max_delta_log: usize,
  members_sorted: OnceCell<Vec<MemberInfo>>,
  cached_topo: OnceCell<Rc<ClusterTopo>>,
}

impl Default for TopoView {
  fn default() -> Self {
    Self::new(DEFAULT_MAX_DELTA_LOG)
  }
}

impl TopoView {
  /// Creates an empty topology view retaining up to `max_delta_log` incremental deltas.
  pub fn new(max_delta_log: usize) -> Self {
    Self {
      ver: TopoVer(0),
      tombstone_gc_ver: TopoVer(0),
      ring: None,
      member_map: HashMap::new(),
      shard_override: HashMap::new(),
      shard_tombstone: HashMap::new(),
      prefix_override: BTreeMap::new(),
      prefix_index: OnceCell::new(),
      prefix_tombstone: BTreeMap::new(),
      shard_max_epoch: HashMap::new(),
      shard_hint: HashMap::new(),
      delta_log: VecDeque::new(),
      pending_deltas: BTreeMap::new(),
      max_delta_log: max_delta_log.max(1),
      members_sorted: OnceCell::new(),
      cached_topo: OnceCell::new(),
    }
  }

  /// Returns the highest contiguous topology commit version applied locally.
  #[inline]
  pub const fn ver(&self) -> TopoVer {
    self.ver
  }

  /// Returns the monotonic tombstone garbage-collection watermark.
  #[inline]
  pub const fn tombstone_gc_ver(&self) -> TopoVer {
    self.tombstone_gc_ver
  }

  /// Borrows the incrementally maintained [`NodeRing`], if at least one `DATA`-ready member is active.
  #[inline]
  pub const fn ring(&self) -> Option<&NodeRing> {
    self.ring.as_ref()
  }

  /// Returns the shared immutable [`ClusterTopo`] snapshot without cloning members.
  #[inline]
  pub fn cluster_topo(&self) -> Rc<ClusterTopo> {
    Rc::clone(self.cached_topo.get_or_init(|| {
      let member_li = self.members_sorted.get_or_init(|| {
        let mut li: Vec<MemberInfo> = self.member_map.values().cloned().collect();
        li.sort_unstable_by_key(|m| m.id);
        li
      });
      Rc::new(ClusterTopo {
        ver: self.ver,
        member_li: member_li.clone(),
      })
    }))
  }

  /// Returns the missing contiguous commit version range when out-of-order deltas are buffered.
  pub fn pending_gap(&self) -> Option<(TopoVer, TopoVer)> {
    let first_pending = self.pending_deltas.keys().next().copied()?;
    let expected = TopoVer(self.ver.0.saturating_add(1));
    if first_pending > expected {
      Some((expected, TopoVer(first_pending.0.saturating_sub(1))))
    } else {
      None
    }
  }

  /// Returns the number of incremental deltas currently held in the ring buffer.
  #[inline]
  pub fn delta_log_len(&self) -> usize {
    self.delta_log.len()
  }

  /// Returns the number of out-of-order future deltas currently buffered.
  #[inline]
  pub fn pending_delta_len(&self) -> usize {
    self.pending_deltas.len()
  }

  /// Looks up a single member record.
  #[inline]
  pub fn member(&self, id: NodeId) -> Option<&MemberInfo> {
    self.member_map.get(&id)
  }

  /// Returns all members currently in [`MemberState::Active`] sorted by `NodeId`.
  pub fn active_member_li(&self) -> Vec<NodeId> {
    let mut active_li: Vec<NodeId> = self
      .member_map
      .values()
      .filter(|m| m.state == MemberState::Active)
      .map(|m| m.id)
      .collect();
    active_li.sort_unstable();
    active_li
  }

  /// Returns all `Active` members whose `DATA` role is ready, sorted by `NodeId`.
  pub fn active_data_member_li(&self) -> Vec<NodeId> {
    let mut data_li: Vec<NodeId> = self
      .member_map
      .values()
      .filter(|m| is_ring_eligible(m))
      .map(|m| m.id)
      .collect();
    data_li.sort_unstable();
    data_li
  }

  #[inline]
  fn next_ver(&self) -> TopoVer {
    TopoVer(self.ver.0.saturating_add(1))
  }

  pub(crate) fn invalidate_cached_topo(&mut self, member_changed: bool) {
    if member_changed {
      self.members_sorted.take();
    }
    self.cached_topo.take();
  }

  fn record_delta(&mut self, delta: TopoDelta) {
    self.ver = self.ver.max(delta.ver);
    if self.delta_log.len() == self.max_delta_log {
      self.delta_log.pop_front();
    }
    self.delta_log.push_back(delta);
  }

  fn commit_local_delta(&mut self, delta: TopoDelta) -> TopoResult<TopoDelta> {
    let (_, member_changed) = self.apply_delta_ops(&delta)?;
    self.record_delta(delta.clone());
    self.invalidate_cached_topo(member_changed);
    Ok(delta)
  }

  /// Admits a new member or re-admits a `Down` member with strictly higher `incarnation` as `Joining`
  /// using [`Locality::default()`].
  pub fn join_member(
    &mut self,
    id: NodeId,
    incarnation: u64,
    endpoint_li: NodeEndpointSet,
    roles: NodeRoleMask,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    self.join_member_in_locality(id, incarnation, (Locality::default(), endpoint_li), roles, now_ms)
  }

  /// Admits a new member or re-admits a `Down` member with explicit `(locality, endpoint_li)`.
  pub fn join_member_in_locality(
    &mut self,
    id: NodeId,
    incarnation: u64,
    net: (Locality, NodeEndpointSet),
    roles: NodeRoleMask,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let (locality, endpoint_li) = net;
    endpoint_li
      .validate()
      .map_err(|_| TopoErr::InvalidEndpoint("endpoint set failed validation"))?;
    if let Some(existing) = self.member_map.get(&id) {
      if existing.state != MemberState::Down {
        return Err(TopoErr::InvalidTransition {
          from: existing.state,
          to: MemberState::Joining,
        });
      }
      if incarnation <= existing.incarnation {
        return Err(TopoErr::StaleIncarnation {
          current: existing.incarnation,
          incoming: incarnation,
        });
      }
    }
    let ver = self.next_ver();
    let delta = TopoDelta {
      ver,
      op_li: vec![TopoOp::UpsertMember {
        id,
        incarnation,
        locality,
        endpoint_li,
        state: MemberState::Joining,
        roles,
        ready_roles: NodeRoleMask::EMPTY,
        last_seen_ms: now_ms,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Updates `endpoint_li` on a non-`Down` member at the same `incarnation` without altering
  /// `incarnation`, `state`, `ready_roles`, shard grants, or ring slots.
  pub fn update_endpoints(
    &mut self,
    id: NodeId,
    incarnation: u64,
    endpoint_li: NodeEndpointSet,
    expected_ver: TopoVer,
    now_ms: DeadlineMs,
  ) -> TopoResult<Option<TopoDelta>> {
    endpoint_li
      .validate()
      .map_err(|_| TopoErr::InvalidEndpoint("endpoint set failed validation"))?;
    let existing = self.member_map.get(&id).ok_or(TopoErr::MemberNotFound(id))?;
    if incarnation != existing.incarnation {
      return Err(TopoErr::StaleIncarnation { current: existing.incarnation, incoming: incarnation });
    }
    if existing.state == MemberState::Down {
      return Err(TopoErr::InvalidTransition { from: MemberState::Down, to: MemberState::Down });
    }
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer { current: self.ver, incoming: expected_ver });
    }
    if existing.endpoint_li == endpoint_li {
      return Ok(None);
    }
    let ver = self.next_ver();
    let delta = TopoDelta {
      ver,
      op_li: vec![TopoOp::UpsertMember {
        id,
        incarnation,
        locality: existing.locality,
        endpoint_li,
        state: existing.state,
        roles: existing.roles,
        ready_roles: existing.ready_roles,
        last_seen_ms: now_ms,
      }],
    };
    self.commit_local_delta(delta).map(Some)
  }

  /// Promotes a `Joining` member to `Active` or updates `ready_roles` on an `Active` member.
  pub fn activate_member(
    &mut self,
    id: NodeId,
    incarnation: u64,
    ready_roles: NodeRoleMask,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let existing = self
      .member_map
      .get(&id)
      .ok_or(TopoErr::MemberNotFound(id))?;
    if incarnation != existing.incarnation {
      return Err(TopoErr::StaleIncarnation {
        current: existing.incarnation,
        incoming: incarnation,
      });
    }
    if !matches!(existing.state, MemberState::Joining | MemberState::Active) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Active,
      });
    }
    if !existing.roles.contains(ready_roles) {
      return Err(TopoErr::InvalidRole(
        "ready_roles contains bits absent from configured roles",
      ));
    }
    let ver = self.next_ver();
    let delta = TopoDelta {
      ver,
      op_li: vec![TopoOp::UpsertMember {
        id,
        incarnation,
        locality: existing.locality,
        endpoint_li: existing.endpoint_li.clone(),
        state: MemberState::Active,
        roles: existing.roles,
        ready_roles,
        last_seen_ms: now_ms,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Transitions an `Active` member to `Draining`, removing it from `NodeRing` and clearing readiness.
  pub fn begin_drain(
    &mut self,
    id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let existing = self
      .member_map
      .get(&id)
      .ok_or(TopoErr::MemberNotFound(id))?;
    if incarnation != existing.incarnation {
      return Err(TopoErr::StaleIncarnation {
        current: existing.incarnation,
        incoming: incarnation,
      });
    }
    if !existing.state.can_transition_to(MemberState::Draining) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Draining,
      });
    }
    let ver = self.next_ver();
    let delta = TopoDelta {
      ver,
      op_li: vec![TopoOp::UpsertMember {
        id,
        incarnation,
        locality: existing.locality,
        endpoint_li: existing.endpoint_li.clone(),
        state: MemberState::Draining,
        roles: existing.roles,
        ready_roles: NodeRoleMask::EMPTY,
        last_seen_ms: now_ms,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Marks a member `Down` when `incarnation` matches the active instance.
  pub fn mark_down(
    &mut self,
    id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let existing = self
      .member_map
      .get(&id)
      .ok_or(TopoErr::MemberNotFound(id))?;
    if incarnation != existing.incarnation {
      return Err(TopoErr::StaleIncarnation {
        current: existing.incarnation,
        incoming: incarnation,
      });
    }
    if !existing.state.can_transition_to(MemberState::Down) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Down,
      });
    }
    let ver = self.next_ver();
    let delta = TopoDelta {
      ver,
      op_li: vec![TopoOp::UpsertMember {
        id,
        incarnation,
        locality: existing.locality,
        endpoint_li: existing.endpoint_li.clone(),
        state: MemberState::Down,
        roles: existing.roles,
        ready_roles: NodeRoleMask::EMPTY,
        last_seen_ms: now_ms,
      }],
    };
    self.commit_local_delta(delta)
  }

  /// Records a member heartbeat if `incarnation` matches and the member is not `Down`.
  pub fn heartbeat_member(
    &mut self,
    id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> TopoResult<()> {
    let member = self
      .member_map
      .get_mut(&id)
      .ok_or(TopoErr::MemberNotFound(id))?;
    if incarnation != member.incarnation {
      return Err(TopoErr::StaleIncarnation {
        current: member.incarnation,
        incoming: incarnation,
      });
    }
    if member.state == MemberState::Down {
      return Err(TopoErr::InvalidTransition {
        from: MemberState::Down,
        to: MemberState::Active,
      });
    }
    if now_ms > member.last_seen_ms {
      // Update probe timestamp in-place without invalidating the versioned ClusterTopo snapshot.
      member.last_seen_ms = now_ms;
    }
    Ok(())
  }

  fn apply_ring_transition(
    &mut self,
    ring_order: Vec<NodeId>,
    ring_diff: HashMap<NodeId, bool>,
  ) -> TopoResult<()> {
    for node in ring_order {
      let Some(&is_add) = ring_diff.get(&node) else {
        continue;
      };
      let ring_id = to_ring_node(node);
      if is_add {
        match self.ring.as_mut() {
          None => {
            self.ring = Some(NodeRing::new(&[ring_id])?);
          }
          Some(ring) => {
            if !ring.contains(ring_id) {
              ring.add_node(ring_id)?;
            }
          }
        }
      } else {
        let remove_last = self
          .ring
          .as_ref()
          .is_some_and(|r| r.contains(ring_id) && r.node_count() == 1);
        if remove_last {
          self.ring = None;
        } else if let Some(ring) = self.ring.as_mut()
          && ring.contains(ring_id)
        {
          ring.remove_node(ring_id)?;
        }
      }
    }
    Ok(())
  }

  pub(crate) fn apply_delta_ops(&mut self, delta: &TopoDelta) -> TopoResult<(bool, bool)> {
    let mut changed = false;
    let mut member_changed = false;
    let mut ring_diff: HashMap<NodeId, bool> = HashMap::new();
    let mut ring_order: Vec<NodeId> = Vec::new();

    for op in &delta.op_li {
      match op {
        TopoOp::UpsertMember {
          id,
          incarnation,
          locality,
          endpoint_li,
          state,
          roles,
          ready_roles,
          last_seen_ms,
        } => {
          let was_eligible = self.member_map.get(id).is_some_and(is_ring_eligible);
          let accept = self.member_map.get(id).is_none_or(|existing| {
            *incarnation > existing.incarnation
              || (*incarnation == existing.incarnation && delta.ver > existing.ver)
          });
          if accept {
            let next_info = MemberInfo {
              id: *id,
              incarnation: *incarnation,
              locality: *locality,
              endpoint_li: endpoint_li.clone(),
              state: *state,
              roles: *roles,
              ready_roles: *ready_roles,
              ver: delta.ver,
              last_seen_ms: *last_seen_ms,
            };
            let now_eligible = is_ring_eligible(&next_info);
            if was_eligible != now_eligible {
              let add = !was_eligible && now_eligible;
              if let Some(prev) = ring_diff.get(id).copied() {
                if prev != add {
                  ring_diff.remove(id);
                }
              } else {
                ring_order.push(*id);
                ring_diff.insert(*id, add);
              }
            }
            self.member_map.insert(*id, next_info);
            changed = true;
            member_changed = true;
          }
        }
        TopoOp::SetShardOverride { shard, entry } => {
          let accept = self
            .shard_max_epoch_get(*shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.shard_tombstone.remove(shard);
            self.record_shard_max_epoch(*shard, entry.epoch);
            self.shard_override.insert(
              *shard,
              ShardOverrideRecord {
                entry: *entry,
                ver: delta.ver,
              },
            );
            if self
              .shard_hint
              .get(shard)
              .is_some_and(|hint| hint.epoch <= entry.epoch)
            {
              self.shard_hint.remove(shard);
            }
            changed = true;
          }
        }
        TopoOp::ClearShardOverride { shard } => {
          let prev_epoch = self
            .shard_override
            .remove(shard)
            .map(|rec| rec.entry.epoch)
            .or_else(|| self.shard_max_epoch_get(*shard))
            .unwrap_or(Epoch(0));
          self.record_shard_max_epoch(*shard, prev_epoch);
          self.shard_tombstone.insert(
            *shard,
            TombstoneRecord {
              epoch: prev_epoch,
              ver: delta.ver,
            },
          );
          if self
            .shard_hint
            .get(shard)
            .is_some_and(|hint| hint.epoch <= prev_epoch)
          {
            self.shard_hint.remove(shard);
          }
          changed = true;
        }
        TopoOp::SetPrefixOverride {
          prefix,
          target_shard,
          entry,
        } => {
          let accept = self
            .shard_max_epoch_get(*target_shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.prefix_tombstone.remove(prefix);
            self.record_shard_max_epoch(*target_shard, entry.epoch);
            self.prefix_index.take();
            self.prefix_override.insert(
              prefix.clone(),
              PrefixOverrideRecord {
                target_shard: *target_shard,
                entry: *entry,
                ver: delta.ver,
              },
            );
            changed = true;
          }
        }
        TopoOp::ClearPrefixOverride { prefix } => {
          let prev_epoch = self
            .prefix_override
            .remove(prefix)
            .map(|rec| {
              self.prefix_index.take();
              rec.entry.epoch
            })
            .unwrap_or(Epoch(0));
          self.prefix_tombstone.insert(
            prefix.clone(),
            TombstoneRecord {
              epoch: prev_epoch,
              ver: delta.ver,
            },
          );
          changed = true;
        }
      }
    }

    if !ring_diff.is_empty() {
      self.apply_ring_transition(ring_order, ring_diff)?;
    }
    Ok((changed, member_changed))
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering future gaps within window.
  pub fn apply_ordered(&mut self, delta: TopoDelta) -> TopoResult<ApplyOutcome> {
    let byte_len = delta_byte_len(&delta);
    if byte_len > MAX_DELTA_BATCH_BYTES {
      return Err(TopoErr::BatchTooLarge {
        byte_len,
        max_byte: MAX_DELTA_BATCH_BYTES,
      });
    }
    if delta.ver <= self.ver || delta.ver <= self.tombstone_gc_ver {
      return Ok(ApplyOutcome::IgnoredStale);
    }
    let expected = TopoVer(self.ver.0.saturating_add(1));
    if delta.ver > expected {
      if !self.pending_deltas.contains_key(&delta.ver) {
        let dist = delta.ver.0.saturating_sub(self.ver.0);
        if dist > self.max_delta_log as u64 || self.pending_deltas.len() >= self.max_delta_log {
          return Err(TopoErr::NeedCatchUp {
            current: self.ver,
            incoming: delta.ver,
            window: self.max_delta_log,
          });
        }
        self.pending_deltas.insert(delta.ver, delta);
      }
      let first_pending = self
        .pending_deltas
        .keys()
        .next()
        .copied()
        .unwrap_or(expected);
      return Ok(ApplyOutcome::BufferedGap {
        missing_from: expected,
        missing_to: TopoVer(first_pending.0.saturating_sub(1)),
      });
    }

    let mut applied_li = Vec::new();
    let (_, mut member_changed) = self.apply_delta_ops(&delta)?;
    self.record_delta(delta.clone());
    applied_li.push(delta);

    while let Some(next) = self
      .pending_deltas
      .remove(&TopoVer(self.ver.0.saturating_add(1)))
    {
      let (_, next_member_changed) = self.apply_delta_ops(&next)?;
      member_changed |= next_member_changed;
      self.record_delta(next.clone());
      applied_li.push(next);
    }
    self.invalidate_cached_topo(member_changed);
    Ok(ApplyOutcome::Applied(applied_li))
  }

  /// Feeds a bounded-byte sequence of deltas through [`Self::apply_ordered`], propagating overflow errors.
  pub fn apply_ordered_batch(
    &mut self,
    deltas: impl IntoIterator<Item = TopoDelta>,
  ) -> TopoResult<Vec<TopoDelta>> {
    let mut applied = Vec::new();
    let mut batch_bytes = 0_usize;
    for delta in deltas {
      batch_bytes = batch_bytes.saturating_add(delta_byte_len(&delta));
      if batch_bytes > MAX_DELTA_BATCH_BYTES {
        return Err(TopoErr::BatchTooLarge {
          byte_len: batch_bytes,
          max_byte: MAX_DELTA_BATCH_BYTES,
        });
      }
      if let ApplyOutcome::Applied(mut batch) = self.apply_ordered(delta)? {
        applied.append(&mut batch);
      }
    }
    Ok(applied)
  }

  /// Returns retained incremental deltas newer than `since`, or `None` if a snapshot is needed.
  pub fn deltas_since(&self, since: TopoVer) -> Option<Vec<TopoDelta>> {
    if since == self.ver {
      return Some(Vec::new());
    }
    if since > self.ver {
      return None;
    }
    let first = self.delta_log.front()?;
    if first.ver.0 > since.0.saturating_add(1) {
      return None;
    }
    let start = self.delta_log.partition_point(|delta| delta.ver <= since);
    Some(self.delta_log.range(start..).cloned().collect())
  }
}
