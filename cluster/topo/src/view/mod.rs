//! In-memory topology view with contiguous commit-order replay, incremental ring, and snapshots.

mod delta;
mod override_ops;
mod spi;
mod sync;

use std::{
  cell::{Cell, OnceCell, RefCell},
  cmp::Reverse,
  collections::{BTreeMap, BinaryHeap, VecDeque},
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
  types::{OwnerOverride, TopoDelta, TopoOp, validate_member_invariants},
};

/// Default number of recent [`TopoDelta`] records retained for incremental catch-up.
pub const DEFAULT_MAX_DELTA_LOG: usize = 1024;
/// Maximum byte size accepted for a single delta or delta batch.
pub const MAX_DELTA_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Maximum cumulative byte size retained in `delta_log` for incremental catch-up.
pub const MAX_DELTA_LOG_BYTES: usize = 16 * 1024 * 1024;
/// Maximum cumulative byte size buffered in `pending_deltas` before requiring snapshot catch-up.
pub const MAX_PENDING_DELTA_BYTES: usize = MAX_DELTA_BATCH_BYTES;
/// Maximum bounded number of non-authoritative shard failover hints retained in memory.
pub const MAX_SHARD_HINTS: usize = 4096;
/// Maximum number of retired shard epoch watermarks retained after overrides and tombstones clear.
pub const MAX_RETIRED_SHARD_EPOCHS: usize = 4096;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShardMaxEpochRecord {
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

#[inline]
fn to_ring_node(id: NodeId) -> memento_hash::NodeId {
  memento_hash::NodeId(id.0)
}

#[inline]
pub(crate) const fn is_ring_eligible(member: &MemberInfo) -> bool {
  member.is_role_routable(NodeRoleMask::DATA)
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ShardHintCache {
  pub(crate) map: HashMap<ShardId, OwnerOverride>,
  order: VecDeque<(ShardId, u64)>,
  seq_by_shard: HashMap<ShardId, u64>,
  next_seq: u64,
  hint_gen: u64,
}

impl ShardHintCache {
  pub(crate) fn insert(&mut self, shard: ShardId, entry: OwnerOverride) {
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    self.hint_gen = self.hint_gen.wrapping_add(1);
    self.map.insert(shard, entry);
    self.seq_by_shard.insert(shard, seq);
    self.order.push_back((shard, seq));
    self.compact_order();
  }

  pub(crate) fn touch(&mut self, shard: ShardId) {
    if !self.map.contains_key(&shard) {
      return;
    }
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    self.seq_by_shard.insert(shard, seq);
    self.order.push_back((shard, seq));
    self.compact_order();
  }

  pub(crate) fn remove(&mut self, shard: ShardId) -> bool {
    self.seq_by_shard.remove(&shard);
    if self.map.remove(&shard).is_some() {
      self.hint_gen = self.hint_gen.wrapping_add(1);
      true
    } else {
      false
    }
  }

  pub(crate) fn pop_lru(&mut self) -> Option<ShardId> {
    while let Some((shard, seq)) = self.order.pop_front() {
      if self.seq_by_shard.get(&shard) == Some(&seq) {
        self.seq_by_shard.remove(&shard);
        if self.map.remove(&shard).is_some() {
          self.hint_gen = self.hint_gen.wrapping_add(1);
        }
        return Some(shard);
      }
    }
    None
  }

  pub(crate) fn retain(&mut self, mut keep: impl FnMut(&ShardId, &mut OwnerOverride) -> bool) {
    let before = self.map.len();
    let seq_by_shard = &mut self.seq_by_shard;
    self.map.retain(|shard, entry| {
      let ok = keep(shard, entry);
      if !ok {
        seq_by_shard.remove(shard);
      }
      ok
    });
    if self.map.len() != before {
      self.hint_gen = self.hint_gen.wrapping_add(1);
    }
    self.compact_order();
  }

  fn compact_order(&mut self) {
    let cap = self.map.len().saturating_mul(2).max(32);
    if self.order.len() > cap {
      let seq_by_shard = &self.seq_by_shard;
      self
        .order
        .retain(|(shard, seq)| seq_by_shard.get(shard) == Some(seq));
    }
  }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ShardHintStore {
  len: Cell<usize>,
  hint_gen: Cell<u64>,
  inner: RefCell<ShardHintCache>,
}

impl ShardHintStore {
  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.len.get()
  }

  #[inline]
  pub(crate) fn hint_gen(&self) -> u64 {
    self.hint_gen.get()
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.len.get() == 0
  }

  #[inline]
  pub(crate) fn with_ref<R>(&self, f: impl FnOnce(&ShardHintCache) -> R) -> R {
    let cache = self.inner.borrow();
    f(&cache)
  }

  #[inline]
  pub(crate) fn with_mut<R>(&self, f: impl FnOnce(&mut ShardHintCache) -> R) -> R {
    let mut cache = self.inner.borrow_mut();
    let out = f(&mut cache);
    self.len.set(cache.map.len());
    self.hint_gen.set(cache.hint_gen);
    out
  }

  #[inline]
  pub(crate) fn clone_inner(&self) -> Self {
    let cache = self.inner.borrow().clone();
    Self {
      len: Cell::new(cache.map.len()),
      hint_gen: Cell::new(cache.hint_gen),
      inner: RefCell::new(cache),
    }
  }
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
  // Lazily built prefix index kept incrementally synchronized on subsequent mutations.
  prefix_index: OnceCell<PrefixIndex<(ShardId, OwnerOverride)>>,
  prefix_tombstone: BTreeMap<Vec<u8>, TombstoneRecord>,
  prefix_shard_refs: HashMap<ShardId, usize>,
  shard_max_epoch: HashMap<ShardId, ShardMaxEpochRecord>,
  retired_epoch_heap: BinaryHeap<Reverse<(TopoVer, ShardId)>>,
  // Ephemeral unverified failover hints; never exported in snapshots or deltas.
  shard_hint: ShardHintStore,
  delta_log: VecDeque<TopoDelta>,
  delta_log_bytes: usize,
  pending_deltas: BTreeMap<TopoVer, TopoDelta>,
  pending_delta_bytes: usize,
  max_delta_log: usize,
  members_sorted: OnceCell<Rc<[MemberInfo]>>,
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
      prefix_shard_refs: HashMap::new(),
      shard_max_epoch: HashMap::new(),
      retired_epoch_heap: BinaryHeap::new(),
      shard_hint: ShardHintStore::default(),
      delta_log: VecDeque::new(),
      delta_log_bytes: 0,
      pending_deltas: BTreeMap::new(),
      pending_delta_bytes: 0,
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
        Rc::from(li)
      });
      Rc::new(ClusterTopo {
        ver: self.ver,
        member_li: Rc::clone(member_li),
      })
    }))
  }

  /// Returns the number of incremental deltas currently held in the ring buffer.
  #[inline]
  pub fn delta_log_len(&self) -> usize {
    self.delta_log.len()
  }

  /// Returns the cumulative byte size of incremental deltas currently retained in `delta_log`.
  #[inline]
  pub const fn delta_log_bytes(&self) -> usize {
    self.delta_log_bytes
  }

  /// Returns the number of out-of-order future deltas currently buffered.
  #[inline]
  pub fn pending_delta_len(&self) -> usize {
    self.pending_deltas.len()
  }

  /// Returns the cumulative byte budget currently consumed by out-of-order `pending_deltas`.
  #[inline]
  pub const fn pending_delta_bytes(&self) -> usize {
    self.pending_delta_bytes
  }

  pub(crate) fn insert_pending(&mut self, delta: TopoDelta, byte_len: usize) {
    self.pending_deltas.insert(delta.ver, delta);
    self.pending_delta_bytes = self.pending_delta_bytes.saturating_add(byte_len);
  }

  pub(crate) fn remove_pending(&mut self, ver: TopoVer) -> Option<TopoDelta> {
    let delta = self.pending_deltas.remove(&ver)?;
    self.pending_delta_bytes = self
      .pending_delta_bytes
      .saturating_sub(delta_byte_len(&delta));
    Some(delta)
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

  /// Returns the highest known epoch watermark across the target shard and active/tombstone prefix records.
  pub(crate) fn prefix_override_watermark(
    &self,
    prefix: &[u8],
    target_shard: ShardId,
  ) -> Option<Epoch> {
    let shard_ep = self.shard_max_epoch_get(target_shard);
    let active_ep = self.prefix_override.get(prefix).map(|rec| rec.entry.epoch);
    let tomb_ep = self.prefix_tombstone.get(prefix).map(|rec| rec.epoch);
    [shard_ep, active_ep, tomb_ep].into_iter().flatten().max()
  }

  pub(crate) fn record_delta(&mut self, delta: TopoDelta) {
    let byte_len = delta_byte_len(&delta);
    self.ver = self.ver.max(delta.ver);
    while !self.delta_log.is_empty()
      && (self.delta_log.len() >= self.max_delta_log
        || self.delta_log_bytes.saturating_add(byte_len) > MAX_DELTA_LOG_BYTES)
    {
      if let Some(evicted) = self.delta_log.pop_front() {
        self.delta_log_bytes = self
          .delta_log_bytes
          .saturating_sub(delta_byte_len(&evicted));
      }
    }
    self.delta_log_bytes = self.delta_log_bytes.saturating_add(byte_len);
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
    self.join_member_in_locality(
      id,
      incarnation,
      (Locality::default(), endpoint_li),
      roles,
      now_ms,
    )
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
    validate_member_invariants(
      &endpoint_li,
      roles,
      NodeRoleMask::EMPTY,
      MemberState::Joining,
    )?;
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

  fn lookup_member_at_inc(&self, id: NodeId, incarnation: u64) -> TopoResult<&MemberInfo> {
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
    Ok(existing)
  }

  fn member_delta(
    &self,
    existing: &MemberInfo,
    endpoint_li: NodeEndpointSet,
    state: MemberState,
    ready_roles: NodeRoleMask,
    now_ms: DeadlineMs,
  ) -> TopoDelta {
    TopoDelta {
      ver: self.next_ver(),
      op_li: vec![TopoOp::UpsertMember {
        id: existing.id,
        incarnation: existing.incarnation,
        locality: existing.locality,
        endpoint_li,
        state,
        roles: existing.roles,
        ready_roles,
        last_seen_ms: now_ms,
      }],
    }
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
    validate_member_invariants(
      &endpoint_li,
      NodeRoleMask::EMPTY,
      NodeRoleMask::EMPTY,
      MemberState::Active,
    )?;
    let existing = self.lookup_member_at_inc(id, incarnation)?;
    if existing.state == MemberState::Down {
      return Err(TopoErr::MemberDown(id));
    }
    if self.ver != expected_ver {
      return Err(TopoErr::StaleVer {
        current: self.ver,
        incoming: expected_ver,
      });
    }
    if existing.endpoint_li == endpoint_li {
      return Ok(None);
    }
    let delta = self.member_delta(
      existing,
      endpoint_li,
      existing.state,
      existing.ready_roles,
      now_ms,
    );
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
    let existing = self.lookup_member_at_inc(id, incarnation)?;
    if !matches!(existing.state, MemberState::Joining | MemberState::Active) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Active,
      });
    }
    validate_member_invariants(
      &existing.endpoint_li,
      existing.roles,
      ready_roles,
      MemberState::Active,
    )?;
    let delta = self.member_delta(
      existing,
      existing.endpoint_li.clone(),
      MemberState::Active,
      ready_roles,
      now_ms,
    );
    self.commit_local_delta(delta)
  }

  /// Transitions an `Active` member to `Draining`, removing it from `NodeRing` and clearing readiness.
  pub fn begin_drain(
    &mut self,
    id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let existing = self.lookup_member_at_inc(id, incarnation)?;
    if !existing.state.can_transition_to(MemberState::Draining) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Draining,
      });
    }
    let delta = self.member_delta(
      existing,
      existing.endpoint_li.clone(),
      MemberState::Draining,
      NodeRoleMask::EMPTY,
      now_ms,
    );
    self.commit_local_delta(delta)
  }

  /// Marks a member `Down` when `incarnation` matches the active instance.
  pub fn mark_down(
    &mut self,
    id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> TopoResult<TopoDelta> {
    let existing = self.lookup_member_at_inc(id, incarnation)?;
    if !existing.state.can_transition_to(MemberState::Down) {
      return Err(TopoErr::InvalidTransition {
        from: existing.state,
        to: MemberState::Down,
      });
    }
    let delta = self.member_delta(
      existing,
      existing.endpoint_li.clone(),
      MemberState::Down,
      NodeRoleMask::EMPTY,
      now_ms,
    );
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
}
