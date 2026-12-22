//! In-memory topology view with monotonic epochs and idempotent delta merge.

use std::{
  collections::{BTreeMap, VecDeque},
  sync::OnceLock,
};

use anydb_obj_api::Epoch;
use byte_ancestor::PrefixIndex;
use ihash::{HashMap, HashMapExt};
use memento_hash::{NodeId, ShardId};

use crate::{
  error::{TopoErr, TopoResult},
  types::{MemberInfo, MemberState, OverrideReason, OwnerOverride, TopoDelta, TopoOp},
};

/// Default number of recent [`TopoDelta`] records retained for incremental catch-up.
pub const DEFAULT_MAX_DELTA_LOG: usize = 1024;

/// Cluster membership and hot/failover override view maintained on every node.
#[derive(Debug, Clone)]
pub struct TopoView {
  epoch: Epoch,
  member_map: HashMap<NodeId, MemberInfo>,
  shard_override: HashMap<ShardId, OwnerOverride>,
  shard_tombstone: HashMap<ShardId, Epoch>,
  prefix_override: BTreeMap<Vec<u8>, OwnerOverride>,
  prefix_index: OnceLock<PrefixIndex<OwnerOverride>>,
  prefix_tombstone: BTreeMap<Vec<u8>, Epoch>,
  delta_log: VecDeque<TopoDelta>,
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
      member_map: HashMap::new(),
      shard_override: HashMap::new(),
      shard_tombstone: HashMap::new(),
      prefix_override: BTreeMap::new(),
      prefix_index: OnceLock::new(),
      prefix_tombstone: BTreeMap::new(),
      delta_log: VecDeque::new(),
      max_delta_log: max_delta_log.max(1),
    }
  }

  /// Returns the highest topology epoch observed locally.
  #[inline]
  pub const fn epoch(&self) -> Epoch {
    self.epoch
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
    self.merge_delta(&delta, now_ms);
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
    self.merge_delta(&delta, now_ms);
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

  /// Sets a shard-level override enforcing that `entry.epoch` strictly exceeds the shard's current epoch.
  pub fn set_shard_override_at_epoch(
    &mut self,
    shard: ShardId,
    entry: OwnerOverride,
  ) -> TopoResult<TopoDelta> {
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
    self.merge_delta(&delta, 0);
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
    self.merge_delta(&delta, 0);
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
    if prefix.is_empty() {
      return Err(TopoErr::EmptyPrefix);
    }
    let epoch = self.next_epoch();
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason,
    };
    let delta = TopoDelta {
      epoch,
      op_li: vec![TopoOp::SetPrefixOverride { prefix, entry }],
    };
    self.merge_delta(&delta, 0);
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
    self.merge_delta(&delta, 0);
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

  /// Idempotently merges a possibly out-of-order or duplicated [`TopoDelta`].
  ///
  /// Expiry retains the original epoch, so a clear wins ties against a live
  /// entry. Replaying the same clear against a tombstone remains a no-op.
  /// Returns `true` when at least one local entry changed.
  pub fn merge_delta(&mut self, delta: &TopoDelta, now_ms: u64) -> bool {
    let mut changed = false;
    for op in &delta.op_li {
      match op {
        TopoOp::UpsertMember {
          id,
          addr,
          state,
          epoch,
        } => {
          let accept = self
            .member_map
            .get(id)
            .is_none_or(|existing| *epoch > existing.epoch);
          if accept {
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
    if delta.epoch > self.epoch {
      self.epoch = delta.epoch;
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

  /// Evicts all expired shard and prefix overrides, returning how many were removed.
  pub fn gc_expired(&mut self, now_ms: u64) -> usize {
    let before_shard = self.shard_override.len();
    // Expiry must not let a delayed update restore an older owner.
    self.shard_tombstone.extend(
      self
        .shard_override
        .extract_if(|_, entry| entry.is_expired(now_ms))
        .map(|(shard, entry)| (shard, entry.epoch)),
    );
    let before_prefix = self.prefix_override.len();
    self.prefix_tombstone.extend(
      self
        .prefix_override
        .extract_if(.., |_, entry| entry.is_expired(now_ms))
        .map(|(prefix, entry)| (prefix, entry.epoch)),
    );
    let removed = before_prefix - self.prefix_override.len();
    if removed != 0 {
      self.prefix_index.take();
    }
    (before_shard - self.shard_override.len()) + removed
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

  /// Materializes the full current topology state as one self-contained [`TopoDelta`].
  pub fn snapshot_delta(&self) -> TopoDelta {
    let mut op_li = Vec::with_capacity(
      self.member_map.len()
        + self.shard_override.len()
        + self.prefix_override.len()
        + self.shard_tombstone.len()
        + self.prefix_tombstone.len(),
    );
    let mut member_li: Vec<&MemberInfo> = self.member_map.values().collect();
    member_li.sort_unstable_by_key(|m| m.id);
    for m in member_li {
      op_li.push(TopoOp::UpsertMember {
        id: m.id,
        addr: m.addr.clone(),
        state: m.state,
        epoch: m.epoch,
      });
    }
    let mut shard_li: Vec<(&ShardId, &OwnerOverride)> = self.shard_override.iter().collect();
    shard_li.sort_unstable_by_key(|(s, _)| **s);
    for (shard, entry) in shard_li {
      op_li.push(TopoOp::SetShardOverride {
        shard: *shard,
        entry: *entry,
      });
    }
    for (prefix, entry) in &self.prefix_override {
      op_li.push(TopoOp::SetPrefixOverride {
        prefix: prefix.clone(),
        entry: *entry,
      });
    }
    let mut cleared: Vec<_> = self.shard_tombstone.iter().collect();
    cleared.sort_unstable_by_key(|(shard, _)| **shard);
    op_li.extend(
      cleared
        .into_iter()
        .map(|(&shard, &epoch)| TopoOp::ClearShardOverride { shard, epoch }),
    );
    op_li.extend(self.prefix_tombstone.iter().map(|(prefix, &epoch)| {
      TopoOp::ClearPrefixOverride {
        prefix: prefix.clone(),
        epoch,
      }
    }));
    TopoDelta {
      epoch: self.epoch,
      op_li,
    }
  }
}
