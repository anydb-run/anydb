//! Sans-IO QuePaxa witness replica state machine.

mod catchup;
mod gap;
mod payload;
mod persist;
mod protocol;
mod reads;
mod reconfig;
mod recover;
mod types;

use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  mem::replace,
};
use std::{
  collections::{BTreeMap, BTreeSet, VecDeque},
  rc::Rc,
};

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;

use self::{
  reads::ReadsState,
  recover::CheckpointSnap,
  types::{
    InboundSlotStatus, MAX_PIPELINE_GAP, PendingPersist, PendingReconfig, PersistEffect,
    RegisterEntry,
  },
};
pub use self::{
  reads::{ReadAction, ReadId, ReadReply, ReadReq},
  types::{Action, CFG_LAG, ConsensusCfg, DropReason, Input, MAX_WITNESS_MEMBER},
};
use crate::{
  config::{ConfigCmd, VoterConfig, normalize_voter_li},
  durable::{PersistId, PersistMode, PersistRecord, Snapshot, merge_watermark_pair},
  error::{ConsensusErr, ConsensusResult},
  msg::{Envelope, Msg},
  pipeline_tuner::PipelineTuner,
  proposal::{MAX_SLOT, PriorityRng, SharedBytes, SharedProposal, Slot, ValueKey},
  proposer::{SlotProposer, VoterView},
};

/// Pure Sans-IO witness group replica driven exclusively by [`Replica::step`].
#[derive(Debug)]
pub struct Replica {
  self_id: NodeId,
  initial_voter_li: Vec<NodeId>,
  committed_cfg: VoterConfig,
  cfg_history: Vec<VoterConfig>,
  voter_views: Vec<Rc<VoterView>>,
  member_li: Vec<NodeId>,
  member_set: HashSet<NodeId>,
  preferred_leader: NodeId,
  learner_set: HashSet<NodeId>,
  peer_committed: HashMap<NodeId, Slot>,
  peer_seen: HashSet<NodeId>,
  reconfig_state: Option<PendingReconfig>,
  pending_cfg_idle: Option<(u64, u64)>,
  retransmit_tick: u64,
  heartbeat_tick: u64,
  max_payload_byte: usize,
  rng: PriorityRng,
  incarnation: u64,
  incarnation_persisted: bool,
  next_seq: u64,
  next_persist_id: u64,
  pending_persist: HashMap<PersistId, PendingPersist>,
  unpersisted_slots: HashMap<Slot, usize>,
  live_proposals: HashMap<ValueKey, Option<Slot>>,
  tick_now: u64,
  next_commit_slot: u64,
  durable_next_commit_slot: u64,
  max_known_slot: Option<u64>,
  snap_through: Option<Slot>,
  pending_compact_through: Option<Slot>,
  pending_install_through: Option<Slot>,
  snap_watermarks: BTreeMap<NodeId, (u64, u64)>,
  register_map: HashMap<Slot, RegisterEntry>,
  proposer_map: HashMap<Slot, SlotProposer>,
  decided_map: BTreeMap<Slot, SharedProposal>,
  payload_cache: HashMap<ValueKey, SharedBytes>,
  payload_order: VecDeque<ValueKey>,
  reads: ReadsState,
  gap_first_seen: BTreeMap<Slot, u64>,
  pending_gap_slots: BTreeSet<Slot>,
  tuner: PipelineTuner,
  slot_meta: [(u64, u64, u32); MAX_PIPELINE_GAP as usize],
  fast_path_count: u64,
  fenced: bool,
}

impl Debug for PendingPersist {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("PendingPersist")
      .field("slots", &self.slots)
      .field("effect_cnt", &self.effects.len())
      .field("parked_cnt", &self.parked.len())
      .finish()
  }
}

impl Replica {
  /// Validates `cfg` and constructs a fresh voting witness replica.
  pub fn new(cfg: ConsensusCfg) -> ConsensusResult<Self> {
    Self::build(cfg, false)
  }

  /// Validates `cfg` and constructs a non-voting catch-up candidate (`self_id` absent from `member_li`).
  pub fn new_learner(cfg: ConsensusCfg) -> ConsensusResult<Self> {
    Self::build(cfg, true)
  }

  fn build(cfg: ConsensusCfg, learner_mode: bool) -> ConsensusResult<Self> {
    if cfg.retransmit_tick == 0 || cfg.heartbeat_tick == 0 || cfg.max_payload_byte == 0 {
      return Err(ConsensusErr::InvalidConfig);
    }
    let initial_voter_li = normalize_voter_li(cfg.member_li)?;
    let is_member = initial_voter_li.binary_search(&cfg.self_id).is_ok();
    if learner_mode == is_member {
      return Err(ConsensusErr::InvalidMemberSet);
    }
    let committed_cfg = VoterConfig::genesis(initial_voter_li.clone())?;
    let initial_view = Rc::new(VoterView::from_config(&committed_cfg)?);
    let member_li = committed_cfg.voter_li();
    let mut member_set = HashSet::with_capacity(member_li.len());
    for &id in &member_li {
      member_set.insert(id);
    }
    let preferred_leader = committed_cfg
      .preferred_leader()
      .ok_or(ConsensusErr::InvalidMemberSet)?;
    let max_payload_u32 = cfg.max_payload_byte.min(u32::MAX as usize) as u32;
    let tuner = PipelineTuner::new(
      MAX_PIPELINE_GAP as u32,
      max_payload_u32,
      cfg.retransmit_tick,
      0,
    );
    Ok(Self {
      self_id: cfg.self_id,
      initial_voter_li,
      cfg_history: vec![committed_cfg.clone()],
      voter_views: vec![initial_view],
      committed_cfg,
      member_li,
      member_set,
      preferred_leader,
      learner_set: HashSet::new(),
      peer_committed: HashMap::new(),
      peer_seen: HashSet::new(),
      reconfig_state: None,
      pending_cfg_idle: None,
      retransmit_tick: cfg.retransmit_tick,
      heartbeat_tick: cfg.heartbeat_tick,
      max_payload_byte: cfg.max_payload_byte,
      rng: PriorityRng::new(cfg.self_id),
      incarnation: 1,
      incarnation_persisted: false,
      next_seq: 1,
      next_persist_id: 1,
      pending_persist: HashMap::new(),
      unpersisted_slots: HashMap::new(),
      live_proposals: HashMap::new(),
      tick_now: 0,
      next_commit_slot: 0,
      durable_next_commit_slot: 0,
      max_known_slot: None,
      snap_through: None,
      pending_compact_through: None,
      pending_install_through: None,
      snap_watermarks: BTreeMap::new(),
      register_map: HashMap::new(),
      proposer_map: HashMap::new(),
      decided_map: BTreeMap::new(),
      payload_cache: HashMap::new(),
      payload_order: VecDeque::new(),
      reads: ReadsState::default(),
      gap_first_seen: BTreeMap::new(),
      pending_gap_slots: BTreeSet::new(),
      tuner,
      slot_meta: [(0, 0, 0); MAX_PIPELINE_GAP as usize],
      fast_path_count: 0,
      fenced: false,
    })
  }

  /// Returns this replica's identifier.
  #[inline]
  pub const fn self_id(&self) -> NodeId {
    self.self_id
  }

  /// Returns this replica's monotonically increasing instance incarnation.
  #[inline]
  pub const fn incarnation(&self) -> u64 {
    self.incarnation
  }

  /// Returns whether the current startup incarnation is durable.
  #[inline]
  #[must_use]
  pub const fn is_incarnation_persisted(&self) -> bool {
    self.incarnation_persisted
  }

  /// Returns whether the startup incarnation still needs to be persisted.
  #[inline]
  #[must_use]
  pub fn needs_startup_incarnation_persist(&self) -> bool {
    !self.fenced && !self.incarnation_persisted
  }

  /// Returns a persistence action durably recording this startup incarnation when needed.
  ///
  /// Callers must ack the returned [`Action::Persist`] before opening sync reads so
  /// consecutive read-only restarts never reuse an incarnation.
  #[must_use]
  pub fn startup_incarnation_actions(&mut self) -> Vec<Action> {
    if self.fenced || self.incarnation_persisted {
      return Vec::new();
    }
    let records = vec![PersistRecord::Incarnation(self.incarnation)];
    let id = self.track_persist(&records, Vec::new());
    vec![Action::Persist {
      id,
      mode: PersistMode::Append,
      records,
      then: Vec::new(),
    }]
  }

  /// Returns the sorted current active voter list.
  #[inline]
  pub fn member_li(&self) -> &[NodeId] {
    &self.member_li
  }

  /// Returns this replica's current logical clock tick.
  #[inline]
  pub const fn tick_now(&self) -> u64 {
    self.tick_now
  }

  /// Returns the majority (or joint intersecting) quorum size of the active configuration.
  #[inline]
  pub fn quorum(&self) -> usize {
    self.committed_cfg.quorum()
  }

  /// Returns the deterministic preferred leader for round-1 fast path.
  #[inline]
  pub const fn preferred_leader(&self) -> NodeId {
    self.preferred_leader
  }

  /// Returns the next uncommitted slot index based on durably committed state.
  #[inline]
  pub const fn next_commit_slot(&self) -> Slot {
    Slot(self.durable_next_commit_slot)
  }

  /// Returns the highest durably and contiguously committed slot, if any.
  #[inline]
  pub const fn committed_slot(&self) -> Option<Slot> {
    if self.durable_next_commit_slot == 0 {
      None
    } else {
      Some(Slot(self.durable_next_commit_slot - 1))
    }
  }

  /// Returns the highest durably compacted snapshot slot, if any.
  #[inline]
  pub const fn snap_through(&self) -> Option<Slot> {
    self.snap_through
  }

  /// Returns the number of slots decided on the round-1 leader fast path.
  #[inline]
  pub const fn fast_path_count(&self) -> u64 {
    self.fast_path_count
  }

  /// Returns `true` when this replica has permanently fenced itself.
  #[inline]
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  /// Returns the maximum allowed proposal payload length in bytes.
  #[inline]
  pub const fn max_payload_byte(&self) -> usize {
    self.max_payload_byte
  }

  /// Returns the next slot index to be attempted by a local proposal.
  #[inline]
  pub fn next_open_slot_hint(&self) -> Slot {
    self.next_open_slot()
  }

  /// Returns the online-tuned in-flight proposal window target (`1..=MAX_PIPELINE_GAP`).
  #[inline]
  #[must_use]
  pub const fn pipeline_window(&self) -> usize {
    self.tuner.current() as usize
  }

  /// Returns `true` when active local proposers have reached the tuned concurrency window.
  #[inline]
  #[must_use]
  pub fn is_pipeline_saturated(&self) -> bool {
    self.proposer_map.len() >= self.pipeline_window()
  }

  #[inline]
  pub(super) fn note_local_slot_start(&mut self, slot: Slot, payload_len: usize) {
    let idx = (slot.0 as usize) & (MAX_PIPELINE_GAP as usize - 1);
    self.slot_meta[idx] = (
      slot.0,
      self.tick_now,
      payload_len.min(u32::MAX as usize) as u32,
    );
  }

  #[inline]
  pub(super) fn finish_local_slot_tuner(&mut self, slot: Slot) {
    let idx = (slot.0 as usize) & (MAX_PIPELINE_GAP as usize - 1);
    let (meta_slot, start_tick, weight) = self.slot_meta[idx];
    if meta_slot == slot.0 && weight > 0 {
      self.slot_meta[idx] = (0, 0, 0);
      let res = self.tick_now.saturating_sub(start_tick);
      let _ = self
        .tuner
        .on_slot_committed(weight, res, res, self.tick_now);
    }
  }

  /// Returns `true` while local proposal, register, or decided state still blocks commit progress.
  #[inline]
  #[must_use]
  pub fn has_uncommitted_pipeline(&self) -> bool {
    !self.proposer_map.is_empty()
      || self
        .register_map
        .keys()
        .any(|&s| s.0 >= self.next_commit_slot)
      || self
        .decided_map
        .keys()
        .next_back()
        .is_some_and(|&s| s.0 >= self.next_commit_slot)
  }

  /// Permanently fences this replica, fails pending read barriers, and emits
  /// [`Action::Dropped`] for unfinished local proposals.
  pub fn fence(&mut self) -> Vec<Action> {
    if self.fenced {
      return Vec::new();
    }
    self.fenced = true;
    self.reconfig_state = None;
    self.pending_cfg_idle = None;
    self.pending_persist.clear();
    self.unpersisted_slots.clear();
    self.pending_gap_slots.clear();
    self.proposer_map.clear();
    let read_acts = self.fence_pending_reads();
    if read_acts.is_empty() {
      self.reads.bump_finished_seq();
    } else {
      let mut ignored = Vec::new();
      self.emit_internal_read_actions(read_acts, &mut ignored);
    }
    let mut dropped: Vec<(ValueKey, Option<Slot>)> = self.live_proposals.drain().collect();
    dropped.sort_unstable_by_key(|(key, _)| *key);
    dropped
      .into_iter()
      .map(|(key, slot)| Action::Dropped {
        key,
        slot,
        reason: DropReason::Fenced,
      })
      .collect()
  }

  fn snapshot_watermarks_through(&self, through: Slot) -> Vec<(NodeId, u64, u64)> {
    let mut merged = self.snap_watermarks.clone();
    for (_, prop) in self.decided_map.range(..=through) {
      merge_origin_watermark(&mut merged, prop.key);
    }
    merged
      .into_iter()
      .map(|(origin, (inc, seq))| (origin, inc, seq))
      .collect()
  }

  /// Returns `true` while any persistence operation or commit-frontier advance awaits acknowledgement.
  #[inline]
  #[must_use]
  pub fn has_pending_persist(&self) -> bool {
    !self.pending_persist.is_empty() || self.durable_next_commit_slot < self.next_commit_slot
  }

  /// Validates static preconditions for compacting through `slot` without checking in-flight appends.
  pub fn validate_compact_slot(&self, slot: Slot) -> ConsensusResult<()> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    if slot.0 >= self.durable_next_commit_slot {
      return Err(ConsensusErr::UncommittedCompact {
        slot,
        next_commit: Slot(self.durable_next_commit_slot),
      });
    }
    if let Some(cur_snap) = self.snap_through
      && slot <= cur_snap
    {
      return Err(ConsensusErr::StaleSnapshot {
        snap_slot: slot,
        local_slot: cur_snap,
      });
    }
    if self.pending_install_through.is_some() {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    if let Some(pending_snap) = self.pending_compact_through
      && slot <= pending_snap
    {
      return Err(ConsensusErr::StaleSnapshot {
        snap_slot: slot,
        local_slot: pending_snap,
      });
    }
    Ok(())
  }

  pub(super) fn has_decided_config_from(&self, start: Slot) -> bool {
    self
      .decided_map
      .range(start..)
      .any(|(_, p)| ConfigCmd::is_config_payload(p.payload()))
  }

  fn has_unconfirmed_config_after(&self, slot: Slot) -> bool {
    let start = Slot(self.durable_next_commit_slot.max(slot.0.saturating_add(1)));
    self.has_decided_config_from(start)
  }

  /// Prepares an atomic checkpoint through `slot`; memory compaction completes on [`Input::Persisted`].
  pub fn compact_through(
    &mut self,
    slot: Slot,
    state_byte: Vec<u8>,
  ) -> ConsensusResult<(Snapshot, Action)> {
    self.validate_compact_slot(slot)?;
    if self.has_pending_persist() || self.has_unconfirmed_config_after(slot) {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    let next_slot = Slot(slot.0.saturating_add(1));
    let next_cfg = self.config_at(next_slot).clone();
    let max_eff = Slot(slot.0.saturating_add(CFG_LAG));
    let pending_cfg = self
      .cfg_history
      .iter()
      .rfind(|cfg| {
        cfg.cfg_epoch > next_cfg.cfg_epoch
          && cfg.effective_slot > next_slot
          && cfg.effective_slot <= max_eff
      })
      .cloned();
    let watermarks = self.snapshot_watermarks_through(slot);
    let snap = Snapshot::new_with_cfg(slot, state_byte, next_cfg)
      .with_pending_cfg(pending_cfg)
      .with_origin_watermarks(watermarks);
    self.pending_compact_through = Some(slot);
    let records = self.export_checkpoint_with_cfg(
      Some(CheckpointSnap::Full(snap.clone())),
      self.durable_next_commit_slot,
      self.committed_cfg.clone(),
      self.incarnation,
    );
    let id = self.track_persist(&records, vec![PersistEffect::Compact { through: slot }]);
    let action = Action::Persist {
      id,
      mode: PersistMode::Replace,
      records,
      then: Vec::new(),
    };
    Ok((snap, action))
  }

  /// Admits a local proposal and returns its unique [`ValueKey`] alongside initial actions.
  pub fn propose(&mut self, payload: Vec<u8>) -> ConsensusResult<(ValueKey, Vec<Action>)> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    let key = self.on_propose(payload, &mut out)?;
    Ok((key, out))
  }

  /// Advances one logical tick, optionally deferring persistence-producing gap recovery and auto-reconfig steps.
  pub fn step_tick(&mut self, drive_reconfig: bool) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    self.on_tick_inner(Some(usize::from(drive_reconfig)), &mut out);
    Ok(out)
  }

  /// Processes durability completion for `id`, gating each follow-up gap recovery and auto-reconfig persist on `can_emit_persist(emitted_persists)`.
  pub fn step_persisted_with(
    &mut self,
    id: PersistId,
    can_emit_persist: impl FnMut(usize) -> bool,
  ) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    self.on_persisted_inner(id, can_emit_persist, &mut out);
    Ok(out)
  }

  /// Returns whether inbound `msg` requires a persistence barrier before acknowledgement.
  #[inline]
  #[must_use]
  pub fn needs_persist_for_env(&self, msg: &Msg) -> bool {
    match msg {
      Msg::Heartbeat { .. } | Msg::CatchUpReq { .. } => {
        self.reconfig_state.is_some() || self.has_pending_effective_config()
      }
      Msg::ReadReq { .. } | Msg::ReadReply { .. } => false,
      Msg::RecordReq { .. }
      | Msg::RecordReply { .. }
      | Msg::Decided { .. }
      | Msg::CatchUpReply { .. } => true,
    }
  }

  /// Returns whether reconfiguration driving may be deferred for `msg` under permit pressure.
  #[inline]
  #[must_use]
  pub const fn can_defer_reconfig_for_env(msg: &Msg) -> bool {
    matches!(msg, Msg::Heartbeat { .. } | Msg::CatchUpReq { .. })
  }

  /// Processes one inbound envelope with explicit reconfiguration-driving control.
  pub fn step_env(&mut self, env: Envelope, drive_reconfig: bool) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    self.on_env_inner(env, drive_reconfig, &mut out);
    Ok(out)
  }

  /// Processes one external event and returns ordered side effects to execute.
  pub fn step(&mut self, input: Input) -> ConsensusResult<Vec<Action>> {
    if let Input::StorageFailed = input {
      if self.fenced {
        return Err(ConsensusErr::Fenced);
      }
      return Ok(self.fence());
    }
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    match input {
      Input::Msg(env) => self.on_env_inner(env, true, &mut out),
      Input::Tick => self.on_tick_inner(None, &mut out),
      Input::Propose { payload } => {
        self.on_propose(payload, &mut out)?;
      }
      Input::InstallSnapshot(snap) => self.on_install_snapshot(snap, &mut out)?,
      Input::InstallSnapshotMeta(meta) => self.on_install_snapshot_meta(meta, &mut out)?,
      Input::Persisted(id) => self.on_persisted_inner(id, |_| true, &mut out),
      Input::StorageFailed => {}
    }
    Ok(out)
  }

  #[inline]
  pub(super) fn check_inbound_slot(&self, slot: Slot, window: u64) -> InboundSlotStatus {
    if slot.0 > MAX_SLOT {
      return InboundSlotStatus::OutOfWindow;
    }
    if self.snap_through.is_some_and(|s| slot <= s) {
      return InboundSlotStatus::Compacted;
    }
    if self.pending_install_through.is_some_and(|s| slot <= s) {
      return InboundSlotStatus::OutOfWindow;
    }
    if slot.0 >= self.next_commit_slot.saturating_add(window) {
      return InboundSlotStatus::OutOfWindow;
    }
    InboundSlotStatus::Active
  }

  #[inline]
  fn note_known_slot(&mut self, slot: Slot) {
    self.max_known_slot = Some(match self.max_known_slot {
      Some(prev) => prev.max(slot.0),
      None => slot.0,
    });
  }

  #[inline]
  fn next_open_slot(&self) -> Slot {
    let next = match self.max_known_slot {
      Some(last) => self.next_commit_slot.max(last.saturating_add(1)),
      None => self.next_commit_slot,
    };
    Slot(next)
  }

  #[inline]
  pub(super) fn is_stale_incarnation_key(&self, key: ValueKey) -> bool {
    self
      .snap_watermarks
      .get(&key.origin)
      .is_some_and(|&(snap_inc, _)| key.incarnation < snap_inc)
  }

  pub(super) fn merge_snap_watermarks(&mut self, entries: &[(NodeId, u64, u64)]) {
    for &(origin, incarnation, seq) in entries {
      let key = ValueKey {
        origin,
        incarnation,
        seq,
      };
      merge_origin_watermark(&mut self.snap_watermarks, key);
    }
  }

  fn prune_through(&mut self, through: Slot, emit_dropped: bool, out: &mut Vec<Action>) {
    if let Some(next_slot) = through.0.checked_add(1) {
      let kept = self.decided_map.split_off(&Slot(next_slot));
      let pruned = replace(&mut self.decided_map, kept);
      for prop in pruned.into_values() {
        self.payload_cache.remove(&prop.key);
      }
    } else {
      self.decided_map.clear();
      self.clear_payload_cache();
    }
    self.register_map.retain(|&s, entry| {
      if s > through {
        true
      } else {
        for p in [
          &entry.register.first,
          &entry.register.agg,
          &entry.register.prev_agg,
        ]
        .into_iter()
        .flatten()
        {
          self.payload_cache.remove(&p.key);
        }
        false
      }
    });
    self.gap_first_seen.retain(|&s, _| s > through);
    self.pending_gap_slots.retain(|&s| s > through);
    self.prune_cfg_history_through(through);
    let mut dropped_keys = Vec::new();
    self.proposer_map.retain(|&s, p| {
      if s <= through {
        self.payload_cache.remove(&p.own_key());
        self.payload_cache.remove(&p.working_shared().key);
        dropped_keys.push((p.own_key(), s));
        false
      } else {
        true
      }
    });
    if emit_dropped {
      let extra: Vec<(ValueKey, Option<Slot>)> = self
        .live_proposals
        .iter()
        .filter_map(|(&k, &slot)| slot.filter(|&s| s <= through).map(|s| (k, Some(s))))
        .collect();
      for (key, s) in dropped_keys {
        self.on_config_slot_lost(s, false);
        if self.live_proposals.remove(&key).is_some() {
          self.payload_cache.remove(&key);
          out.push(Action::Dropped {
            key,
            slot: Some(s),
            reason: DropReason::SnapshotCovered,
          });
        }
      }
      for (key, slot) in extra {
        if self.live_proposals.remove(&key).is_some() {
          self.payload_cache.remove(&key);
          out.push(Action::Dropped {
            key,
            slot,
            reason: DropReason::SnapshotCovered,
          });
        }
      }
    }
    self.finish_payload_prune();
  }
}

pub(super) fn merge_origin_watermark(map: &mut BTreeMap<NodeId, (u64, u64)>, key: ValueKey) {
  let entry = map.entry(key.origin).or_insert((0, 0));
  merge_watermark_pair(entry, key.incarnation, key.seq);
}
