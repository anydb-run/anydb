//! In-memory topology view with contiguous commit-order replay, incremental ring, and snapshots.

mod spi;
mod sync;

use std::{
  cell::OnceCell,
  collections::{BTreeMap, VecDeque},
};

use anydb_spi_obj::Epoch;
use byte_ancestor::PrefixIndex;
use ihash::{HashMap, HashMapExt};
use memento_hash::{NodeId, NodeRing, ShardId};

use crate::{
  error::{TopoErr, TopoResult},
  types::{MemberInfo, MemberState, OverrideReason, OwnerOverride, TopoDelta, TopoOp},
};

/// Default number of recent [`TopoDelta`] records retained for incremental catch-up.
pub const DEFAULT_MAX_DELTA_LOG: usize = 1024;

/// Result of submitting one [`TopoDelta`] to [`TopoView::apply_ordered`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
  /// One or more contiguous deltas were applied in commit order.
  Applied(Vec<TopoDelta>),
  /// Delta epoch is already applied or at/below `tombstone_gc_epoch`.
  IgnoredStale,
  /// Future delta was buffered until missing epochs arrive or snapshot replaces state.
  BufferedGap {
    /// First missing epoch required to resume contiguous replay.
    missing_from: Epoch,
    /// Last missing epoch immediately before the buffered delta.
    missing_to: Epoch,
  },
}

/// Result of synchronizing a [`TopoView`] from an authoritative peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpOutcome {
  /// Local view already matches the peer epoch and watermark.
  UpToDate,
  /// Caught up incrementally by replaying contiguous deltas.
  AppliedDeltas(usize),
  /// Installed a full [`TopoSnapshot`] because deltas fell outside the retention window.
  InstalledSnapshot {
    /// Snapshot commit epoch installed.
    epoch: Epoch,
  },
}

/// Cluster membership, incremental [`NodeRing`], and override view maintained on every node.
#[derive(Debug, Clone)]
pub struct TopoView {
  epoch: Epoch,
  tombstone_gc_epoch: Epoch,
  ring: Option<NodeRing>,
  member_map: HashMap<NodeId, MemberInfo>,
  shard_override: HashMap<ShardId, OwnerOverride>,
  shard_tombstone: HashMap<ShardId, Epoch>,
  prefix_override: BTreeMap<Vec<u8>, OwnerOverride>,
  prefix_index: OnceCell<PrefixIndex<OwnerOverride>>,
  prefix_tombstone: BTreeMap<Vec<u8>, Epoch>,
  delta_log: VecDeque<TopoDelta>,
  pending_deltas: BTreeMap<Epoch, TopoDelta>,
  max_delta_log: usize,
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
      epoch: Epoch(0),
      tombstone_gc_epoch: Epoch(0),
      ring: None,
      member_map: HashMap::new(),
      shard_override: HashMap::new(),
      shard_tombstone: HashMap::new(),
      prefix_override: BTreeMap::new(),
      prefix_index: OnceCell::new(),
      prefix_tombstone: BTreeMap::new(),
      delta_log: VecDeque::new(),
      pending_deltas: BTreeMap::new(),
      max_delta_log: max_delta_log.max(1),
    }
  }

  /// Returns the highest contiguous topology epoch applied locally.
  #[inline]
  pub const fn epoch(&self) -> Epoch {
    self.epoch
  }

  /// Returns the monotonic tombstone garbage-collection watermark.
  #[inline]
  pub const fn tombstone_gc_epoch(&self) -> Epoch {
    self.tombstone_gc_epoch
  }

  /// Borrows the incrementally maintained [`NodeRing`], if at least one member is active.
  #[inline]
  pub const fn ring(&self) -> Option<&NodeRing> {
    self.ring.as_ref()
  }

  /// Returns the missing contiguous epoch range when out-of-order deltas are buffered.
  pub fn pending_gap(&self) -> Option<(Epoch, Epoch)> {
    let first_pending = self.pending_deltas.keys().next().copied()?;
    let expected = Epoch(self.epoch.0.saturating_add(1));
    if first_pending > expected {
      Some((expected, Epoch(first_pending.0.saturating_sub(1))))
    } else {
      None
    }
  }

  /// Returns the number of incremental deltas currently held in the ring buffer.
  #[inline]
  pub fn delta_log_len(&self) -> usize {
    self.delta_log.len()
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

  fn next_epoch(&self) -> Epoch {
    Epoch(self.epoch.0.saturating_add(1))
  }

  fn record_delta(&mut self, delta: TopoDelta) {
    self.epoch = self.epoch.max(delta.epoch);
    if self.delta_log.len() == self.max_delta_log {
      self.delta_log.pop_front();
    }
    self.delta_log.push_back(delta);
  }

  /// Inserts or updates a member record locally, validating address and transition rules.
  pub fn upsert_member(
    &mut self,
    id: NodeId,
    addr: &str,
    state: MemberState,
    now_ms: u64,
  ) -> TopoResult<TopoDelta> {
    if addr.is_empty() {
      return Err(TopoErr::EmptyAddr);
    }
    if let Some(existing) = self.member_map.get(&id)
      && existing.state != state
      && !existing.state.can_transition_to(state)
    {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: state,
      });
    }
    let epoch = self.next_epoch();
    let op = TopoOp::UpsertMember {
      id,
      addr: addr.into(),
      state,
      epoch,
    };
    let delta = TopoDelta {
      epoch,
      op_li: vec![op],
    };
    self.apply_delta_ops(&delta, now_ms)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  /// Transitions an existing member's lifecycle state locally.
  pub fn transition_member(
    &mut self,
    id: NodeId,
    next_state: MemberState,
    now_ms: u64,
  ) -> TopoResult<TopoDelta> {
    let existing = self
      .member_map
      .get(&id)
      .ok_or(TopoErr::MemberNotFound(id))?;
    if !existing.state.can_transition_to(next_state) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: next_state,
      });
    }
    let addr = existing.addr.clone();
    let epoch = self.next_epoch();
    let op = TopoOp::UpsertMember {
      id,
      addr,
      state: next_state,
      epoch,
    };
    let delta = TopoDelta {
      epoch,
      op_li: vec![op],
    };
    self.apply_delta_ops(&delta, now_ms)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  /// Sets a shard-level owner override at a freshly bumped monotonic epoch.
  pub fn set_shard_override(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    expire_ms: Option<u64>,
    reason: OverrideReason,
  ) -> TopoResult<TopoDelta> {
    let epoch = self.next_epoch();
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason,
    };
    self.set_shard_override_at_epoch(shard, entry)
  }

  /// Sets a shard-level override enforcing that `entry.epoch` advances past current and GC watermark.
  pub fn set_shard_override_at_epoch(
    &mut self,
    shard: ShardId,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
    if entry.epoch <= self.tombstone_gc_epoch {
      return Err(TopoErr::StaleEpoch {
        current: self.tombstone_gc_epoch,
        incoming: entry.epoch,
      });
    }
    let current = self.shard_current_epoch(shard);
    if let Some(cur) = current
      && entry.epoch <= cur
    {
      return Err(TopoErr::StaleEpoch {
        current: cur,
        incoming: entry.epoch,
      });
    }
    let delta = TopoDelta {
      epoch: self.epoch.max(entry.epoch),
      op_li: vec![TopoOp::SetShardOverride { shard, entry }],
    };
    self.apply_delta_ops(&delta, 0)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  /// Clears a shard-level override by writing a tombstone at the next epoch.
  pub fn clear_shard_override(&mut self, shard: ShardId) -> TopoResult<TopoDelta> {
    let epoch = self.next_epoch();
    let delta = TopoDelta {
      epoch,
      op_li: vec![TopoOp::ClearShardOverride { shard, epoch }],
    };
    self.apply_delta_ops(&delta, 0)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  /// Sets a hot key-prefix owner override at a freshly bumped monotonic epoch.
  pub fn set_prefix_override(
    &mut self,
    prefix: Vec<u8>,
    owner: NodeId,
    expire_ms: Option<u64>,
    reason: OverrideReason,
  ) -> TopoResult<TopoDelta> {
    let epoch = self.next_epoch();
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason,
    };
    self.set_prefix_override_at_epoch(prefix, entry)
  }

  /// Sets a hot key-prefix override enforcing that `entry.epoch` advances past current and GC watermark.
  pub fn set_prefix_override_at_epoch(
    &mut self,
    prefix: Vec<u8>,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    if entry.epoch <= self.tombstone_gc_epoch {
      return Err(TopoErr::StaleEpoch {
        current: self.tombstone_gc_epoch,
        incoming: entry.epoch,
      });
    }
    if let Some(cur) = self.prefix_current_epoch(&prefix)
      && entry.epoch <= cur
    {
      return Err(TopoErr::StaleEpoch {
        current: cur,
        incoming: entry.epoch,
      });
    }
    let delta = TopoDelta {
      epoch: self.epoch.max(entry.epoch),
      op_li: vec![TopoOp::SetPrefixOverride { prefix, entry }],
    };
    self.apply_delta_ops(&delta, 0)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  /// Clears a hot key-prefix override by writing a tombstone at the next epoch.
  pub fn clear_prefix_override(&mut self, prefix: Vec<u8>) -> TopoResult<TopoDelta> {
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    let epoch = self.next_epoch();
    let delta = TopoDelta {
      epoch,
      op_li: vec![TopoOp::ClearPrefixOverride { prefix, epoch }],
    };
    self.apply_delta_ops(&delta, 0)?;
    self.record_delta(delta.clone());
    Ok(delta)
  }

  fn shard_current_epoch(&self, shard: ShardId) -> Option<Epoch> {
    let ov = self.shard_override.get(&shard).map(|e| e.epoch);
    let tb = self.shard_tombstone.get(&shard).copied();
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  fn prefix_current_epoch(&self, prefix: &[u8]) -> Option<Epoch> {
    let ov = self.prefix_override.get(prefix).map(|e| e.epoch);
    let tb = self.prefix_tombstone.get(prefix).copied();
    match (ov, tb) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (Some(a), None) | (None, Some(a)) => Some(a),
      (None, None) => None,
    }
  }

  fn apply_ring_transition(&mut self, added: Vec<NodeId>, removed: Vec<NodeId>) -> TopoResult<()> {
    for node in added {
      match self.ring.as_mut() {
        None => {
          self.ring = Some(NodeRing::new(&[node])?);
        }
        Some(ring) => {
          if !ring.contains(node) {
            ring.add_node(node)?;
          }
        }
      }
    }
    for node in removed {
      let remove_last = self
        .ring
        .as_ref()
        .is_some_and(|r| r.contains(node) && r.node_count() == 1);
      if remove_last {
        self.ring = None;
      } else if let Some(ring) = self.ring.as_mut()
        && ring.contains(node)
      {
        ring.remove_node(node)?;
      }
    }
    Ok(())
  }

  fn apply_delta_ops(&mut self, delta: &TopoDelta, now_ms: u64) -> TopoResult<bool> {
    let mut changed = false;
    let mut added_active = Vec::new();
    let mut removed_active = Vec::new();

    for op in &delta.op_li {
      match op {
        TopoOp::UpsertMember {
          id,
          addr,
          state,
          epoch,
        } => {
          if *epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let prev_state = self.member_map.get(id).map(|m| m.state);
          let accept = self
            .member_map
            .get(id)
            .is_none_or(|existing| *epoch > existing.epoch);
          if accept {
            let was_active = prev_state == Some(MemberState::Active);
            let now_active = *state == MemberState::Active;
            if !was_active && now_active {
              added_active.push(*id);
              removed_active.retain(|n| n != id);
            } else if was_active && !now_active {
              removed_active.push(*id);
              added_active.retain(|n| n != id);
            }
            self.member_map.insert(
              *id,
              MemberInfo {
                id: *id,
                addr: addr.clone(),
                state: *state,
                epoch: *epoch,
                last_seen_ms: now_ms,
              },
            );
            changed = true;
          }
        }
        TopoOp::SetShardOverride { shard, entry } => {
          if entry.epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let accept = self
            .shard_current_epoch(*shard)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.shard_tombstone.remove(shard);
            self.shard_override.insert(*shard, *entry);
            changed = true;
          }
        }
        TopoOp::ClearShardOverride { shard, epoch } => {
          if *epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let accept = self.shard_override.get(shard).map_or_else(
            || {
              self
                .shard_tombstone
                .get(shard)
                .is_none_or(|cur| epoch > cur)
            },
            |entry| *epoch >= entry.epoch,
          );
          if accept {
            self.shard_override.remove(shard);
            self.shard_tombstone.insert(*shard, *epoch);
            changed = true;
          }
        }
        TopoOp::SetPrefixOverride { prefix, entry } => {
          if entry.epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let accept = self
            .prefix_current_epoch(prefix)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.prefix_tombstone.remove(prefix);
            self.prefix_index.take();
            self.prefix_override.insert(prefix.clone(), *entry);
            changed = true;
          }
        }
        TopoOp::ClearPrefixOverride { prefix, epoch } => {
          if *epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let accept = self.prefix_override.get(prefix).map_or_else(
            || {
              self
                .prefix_tombstone
                .get(prefix)
                .is_none_or(|cur| epoch > cur)
            },
            |entry| *epoch >= entry.epoch,
          );
          if accept {
            if self.prefix_override.remove(prefix).is_some() {
              self.prefix_index.take();
            }
            self.prefix_tombstone.insert(prefix.clone(), *epoch);
            changed = true;
          }
        }
      }
    }

    if !added_active.is_empty() || !removed_active.is_empty() {
      self.apply_ring_transition(added_active, removed_active)?;
    }
    Ok(changed)
  }

  /// Applies a topology delta strictly in contiguous commit order, buffering future gaps.
  pub fn apply_ordered(&mut self, delta: TopoDelta, now_ms: u64) -> TopoResult<ApplyOutcome> {
    if delta.epoch <= self.epoch || delta.epoch <= self.tombstone_gc_epoch {
      return Ok(ApplyOutcome::IgnoredStale);
    }
    let expected = Epoch(self.epoch.0.saturating_add(1));
    if delta.epoch > expected {
      self.pending_deltas.entry(delta.epoch).or_insert(delta);
      let first_pending = self
        .pending_deltas
        .keys()
        .next()
        .copied()
        .unwrap_or(expected);
      return Ok(ApplyOutcome::BufferedGap {
        missing_from: expected,
        missing_to: Epoch(first_pending.0.saturating_sub(1)),
      });
    }

    let mut applied_li = Vec::new();
    self.apply_delta_ops(&delta, now_ms)?;
    self.record_delta(delta.clone());
    applied_li.push(delta);

    while let Some(next) = self
      .pending_deltas
      .remove(&Epoch(self.epoch.0.saturating_add(1)))
    {
      self.apply_delta_ops(&next, now_ms)?;
      self.record_delta(next.clone());
      applied_li.push(next);
    }
    Ok(ApplyOutcome::Applied(applied_li))
  }

  /// Feeds a sequence of deltas through [`Self::apply_ordered`], returning newly applied batches.
  pub fn apply_ordered_batch(
    &mut self,
    deltas: impl IntoIterator<Item = TopoDelta>,
    now_ms: u64,
  ) -> TopoResult<Vec<TopoDelta>> {
    let mut applied = Vec::new();
    for delta in deltas {
      if let ApplyOutcome::Applied(mut batch) = self.apply_ordered(delta, now_ms)? {
        applied.append(&mut batch);
      }
    }
    Ok(applied)
  }

  /// Applies a delta only when contiguous; never skips missing epochs.
  pub fn merge_delta(&mut self, delta: &TopoDelta, now_ms: u64) -> bool {
    matches!(
      self.apply_ordered(delta.clone(), now_ms),
      Ok(ApplyOutcome::Applied(li)) if !li.is_empty()
    )
  }

  /// Installs a failover shard override hint without advancing the contiguous topology epoch.
  pub fn apply_override_hint(&mut self, shard: ShardId, entry: OwnerOverride) -> bool {
    if entry.epoch <= self.tombstone_gc_epoch {
      return false;
    }
    let accept = self
      .shard_current_epoch(shard)
      .is_none_or(|cur| entry.epoch > cur);
    if accept {
      self.shard_tombstone.remove(&shard);
      self.shard_override.insert(shard, entry);
      true
    } else {
      false
    }
  }

  /// Applies override entries from an out-of-band delta without advancing the topology epoch.
  pub fn apply_delta_override_hints(&mut self, delta: &TopoDelta) -> bool {
    let mut changed = false;
    for op in &delta.op_li {
      match op {
        TopoOp::SetShardOverride { shard, entry } => {
          changed |= self.apply_override_hint(*shard, *entry);
        }
        TopoOp::SetPrefixOverride { prefix, entry } => {
          if entry.epoch <= self.tombstone_gc_epoch {
            continue;
          }
          let accept = self
            .prefix_current_epoch(prefix)
            .is_none_or(|cur| entry.epoch > cur);
          if accept {
            self.prefix_tombstone.remove(prefix);
            self.prefix_index.take();
            self.prefix_override.insert(prefix.clone(), *entry);
            changed = true;
          }
        }
        _ => {}
      }
    }
    changed
  }

  /// Returns the longest non-expired prefix override matching `key`.
  pub fn match_prefix_override(&self, key: &[u8], now_ms: u64) -> Option<(NodeId, Epoch)> {
    if self.prefix_override.is_empty() {
      return None;
    }
    // Coalesce updates into a single rebuild, even when replaying a full snapshot.
    let index = self.prefix_index.get_or_init(|| {
      self
        .prefix_override
        .iter()
        .map(|(key, entry)| (key, *entry))
        .collect()
    });
    index
      .matching(key)
      .filter(|(_, entry)| !entry.is_expired(now_ms))
      .last()
      .map(|(_, entry)| (entry.owner, entry.epoch))
  }

  /// Returns the active non-expired override for `shard`, if present.
  pub fn match_shard_override(&self, shard: ShardId, now_ms: u64) -> Option<(NodeId, Epoch)> {
    self
      .shard_override
      .get(&shard)
      .filter(|entry| !entry.is_expired(now_ms))
      .map(|entry| (entry.owner, entry.epoch))
  }

  /// Evicts all expired shard and prefix overrides, recording tombstones above `tombstone_gc_epoch`.
  pub fn gc_expired(&mut self, now_ms: u64) -> usize {
    let gc_wm = self.tombstone_gc_epoch;
    let before_shard = self.shard_override.len();
    for (shard, entry) in self
      .shard_override
      .extract_if(|_, entry| entry.is_expired(now_ms))
    {
      if entry.epoch > gc_wm {
        self.shard_tombstone.insert(shard, entry.epoch);
      }
    }
    let before_prefix = self.prefix_override.len();
    for (prefix, entry) in self
      .prefix_override
      .extract_if(.., |_, entry| entry.is_expired(now_ms))
    {
      if entry.epoch > gc_wm {
        self.prefix_tombstone.insert(prefix, entry.epoch);
      }
    }
    let removed = before_prefix - self.prefix_override.len();
    if removed != 0 {
      self.prefix_index.take();
    }
    (before_shard - self.shard_override.len()) + removed
  }

  /// Advances `tombstone_gc_epoch` up to `up_to.min(self.epoch)` and prunes covered tombstones.
  pub fn compact_tombstones(&mut self, up_to: Epoch) -> usize {
    let target = up_to.min(self.epoch);
    if target <= self.tombstone_gc_epoch {
      return 0;
    }
    self.tombstone_gc_epoch = target;
    let before_shard = self.shard_tombstone.len();
    self.shard_tombstone.retain(|_, &mut ep| ep > target);
    let before_prefix = self.prefix_tombstone.len();
    self.prefix_tombstone.retain(|_, &mut ep| ep > target);
    (before_shard - self.shard_tombstone.len()) + (before_prefix - self.prefix_tombstone.len())
  }

  /// Returns retained incremental deltas newer than `since`, or `None` if a snapshot is needed.
  pub fn deltas_since(&self, since: Epoch) -> Option<Vec<TopoDelta>> {
    if since == self.epoch {
      return Some(Vec::new());
    }
    if since > self.epoch {
      return None;
    }
    let first = self.delta_log.front()?;
    if first.epoch.0 > since.0.saturating_add(1) {
      return None;
    }
    // Local records have nondecreasing epochs, including across deque wraparound.
    let start = self.delta_log.partition_point(|delta| delta.epoch <= since);
    Some(self.delta_log.range(start..).cloned().collect())
  }
}
