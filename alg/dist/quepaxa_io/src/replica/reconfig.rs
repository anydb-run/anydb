//! Voter configuration tracking, catch-up gating, and log-persisted reconfiguration.

use memento_hash::NodeId;

use super::{
  Replica,
  types::{Action, CFG_LAG, MAX_PIPELINE_GAP, PendingReconfig, ReconfigStage, StepBuf},
};
use crate::{
  config::{ConfigCmd, VoterConfig, VoterPhase, normalize_voter_li},
  durable::PersistRecord,
  error::{ConsensusErr, ConsensusResult},
  msg::{Envelope, Msg},
  proposal::{Proposal, SharedProposal, Slot, ValueKey},
  proposer::{ProposerRole, QuorumSpec, SlotProposer},
};

const DRAIN_CATCHUP_GAP: u64 = 4;

impl Replica {
  /// Returns the committed voter configuration currently active at `next_commit_slot`.
  #[inline]
  pub const fn committed_cfg(&self) -> &VoterConfig {
    &self.committed_cfg
  }

  /// Returns the latest committed voter configuration in `cfg_history` (may still be waiting out `CFG_LAG`).
  #[inline]
  pub fn latest_cfg(&self) -> &VoterConfig {
    match self.cfg_history.last() {
      Some(cfg) => cfg,
      None => &self.committed_cfg,
    }
  }

  /// Returns `true` when a committed reconfiguration is waiting to reach its `effective_slot`.
  #[inline]
  pub fn has_pending_effective_config(&self) -> bool {
    self.latest_cfg().effective_slot > Slot(self.durable_next_commit_slot)
  }

  /// Returns `true` when `node` holds voting rights in the active committed configuration.
  #[inline]
  #[must_use]
  pub fn is_voter(&self, node: NodeId) -> bool {
    self.committed_cfg.is_voter(node)
  }

  /// Returns `true` when `node` is currently registered as a non-voting catch-up candidate.
  #[inline]
  #[must_use]
  pub fn is_learner(&self, node: NodeId) -> bool {
    self.learner_set.contains(&node)
  }

  /// Returns all peers requiring network communication (active/scheduled voters, pending config voters, and learners).
  #[must_use]
  pub fn comm_peer_li(&self) -> Vec<NodeId> {
    self.collect_peer_li(self.committed_cfg.voter_li())
  }

  fn collect_peer_li(&self, mut out: Vec<NodeId>) -> Vec<NodeId> {
    for cfg in &self.cfg_history {
      if cfg.effective_slot > Slot(self.durable_next_commit_slot) {
        out.extend(cfg.voter_li());
      }
    }
    if let Some(reconf) = &self.reconfig_state {
      out.extend_from_slice(&reconf.target_li);
    }
    out.extend(self.learner_set.iter().copied());
    out.retain(|&id| id != self.self_id);
    out.sort_unstable();
    out.dedup();
    out
  }

  /// Returns the committed [`VoterConfig`] governing `slot`.
  #[must_use]
  pub fn config_at(&self, slot: Slot) -> &VoterConfig {
    let idx = self
      .cfg_history
      .partition_point(|cfg| cfg.effective_slot <= slot);
    if idx == 0 {
      &self.committed_cfg
    } else {
      &self.cfg_history[idx - 1]
    }
  }

  /// Registers `peer` as a non-voting catch-up candidate and emits an initial heartbeat if committed.
  pub fn add_learner(&mut self, peer: NodeId) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    if peer == self.self_id || self.committed_cfg.is_voter(peer) {
      return Err(ConsensusErr::InvalidReconfig(
        "candidate must differ from self and active voters",
      ));
    }
    self.learner_set.insert(peer);
    let mut out = Vec::new();
    let committed = self.heartbeat_committed_slot();
    out.push(Action::Send(Envelope {
      from: self.self_id,
      to: peer,
      msg: Msg::Heartbeat {
        sender: self.self_id,
        committed_slot: committed,
      },
    }));
    Ok(out)
  }

  /// Removes a non-voting catch-up candidate when not bound to an active reconfiguration.
  pub fn remove_learner(&mut self, peer: NodeId) -> ConsensusResult<()> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    if self.committed_cfg.is_voter(peer)
      || self
        .reconfig_state
        .as_ref()
        .is_some_and(|r| r.candidate_li.contains(&peer))
    {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    self.learner_set.remove(&peer);
    self.peer_committed.remove(&peer);
    self.peer_seen.remove(&peer);
    Ok(())
  }

  /// Initiates a catch-up-gated reconfiguration to `target_voters`, automatically finalizing after `Joint`.
  pub fn begin_reconfig(&mut self, target_voters: Vec<NodeId>) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let (target_li, candidate_li) = self.validate_new_reconfig(target_voters)?;
    for &cand in &candidate_li {
      self.learner_set.insert(cand);
    }
    self.reconfig_state = Some(PendingReconfig {
      target_li,
      candidate_li: candidate_li.clone(),
      auto_finalize: true,
      stage: ReconfigStage::WaitingCatchup,
      drain_deadline_tick: None,
    });
    let mut out = Vec::new();
    let committed = self.heartbeat_committed_slot();
    for cand in candidate_li {
      out.push(Action::Send(Envelope {
        from: self.self_id,
        to: cand,
        msg: Msg::Heartbeat {
          sender: self.self_id,
          committed_slot: committed,
        },
      }));
    }
    self.try_drive_reconfig(&mut out);
    Ok(out)
  }

  /// Proposes `ConfigCmd::Joint` immediately, failing with [`ConsensusErr::CatchupIncomplete`] if any candidate lags.
  pub fn propose_joint(&mut self, target_voters: Vec<NodeId>) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let (target_li, candidate_li) = self.validate_new_reconfig(target_voters)?;
    let gate_slot = self.committed_slot();
    for &cand in &candidate_li {
      if !self.is_candidate_caught_up(cand, gate_slot) {
        return Err(ConsensusErr::CatchupIncomplete(cand));
      }
    }
    if self.has_uncommitted_work() {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    for &cand in &candidate_li {
      self.learner_set.insert(cand);
    }
    self.reconfig_state = Some(PendingReconfig {
      target_li,
      candidate_li,
      auto_finalize: false,
      stage: ReconfigStage::WaitingCatchup,
      drain_deadline_tick: None,
    });
    let mut out = Vec::new();
    self.try_drive_reconfig(&mut out);
    Ok(out)
  }

  /// Finalizes an already-committed and active `Joint` configuration into `Single { new_li }`.
  pub fn propose_finalize(&mut self) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    if !self.committed_cfg.is_voter(self.self_id) {
      return Err(ConsensusErr::NotVoter(self.self_id));
    }
    let VoterPhase::Joint { new_li, .. } = &self.committed_cfg.phase else {
      return Err(ConsensusErr::InvalidReconfig(
        "propose_finalize requires active Joint phase",
      ));
    };
    if self.pending_install_through.is_some()
      || self.has_uncommitted_work()
      || self.has_uncommitted_config()
      || self.has_pending_effective_config()
    {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    let new_li = new_li.clone();
    self.reconfig_state = Some(PendingReconfig {
      target_li: new_li.clone(),
      candidate_li: Vec::new(),
      auto_finalize: false,
      stage: ReconfigStage::JointCommitted,
      drain_deadline_tick: None,
    });
    let mut out = Vec::new();
    let slot = self.submit_config_cmd(
      ConfigCmd::Finalize {
        cfg_epoch: self.committed_cfg.cfg_epoch.saturating_add(1),
        new_li,
      },
      &mut out,
    )?;
    if let Some(reconf) = &mut self.reconfig_state {
      reconf.stage = ReconfigStage::FinalizeInFlight { slot };
    }
    Ok(out)
  }

  fn validate_new_reconfig(
    &self,
    target_voters: Vec<NodeId>,
  ) -> ConsensusResult<(Vec<NodeId>, Vec<NodeId>)> {
    if !self.committed_cfg.is_voter(self.self_id) {
      return Err(ConsensusErr::NotVoter(self.self_id));
    }
    if self.pending_install_through.is_some()
      || self.committed_cfg.is_joint()
      || self.latest_cfg().is_joint()
      || self.reconfig_state.is_some()
      || self.has_uncommitted_config()
      || self.has_pending_effective_config()
    {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    let target_li = normalize_voter_li(target_voters)?;
    let VoterPhase::Single { voter_li: cur_li } = &self.committed_cfg.phase else {
      return Err(ConsensusErr::ReconfigInProgress);
    };
    if target_li == *cur_li {
      return Err(ConsensusErr::InvalidReconfig(
        "target voter set matches current configuration",
      ));
    }
    let candidate_li: Vec<NodeId> = target_li
      .iter()
      .copied()
      .filter(|id| cur_li.binary_search(id).is_err())
      .collect();
    Ok((target_li, candidate_li))
  }

  pub(super) fn is_candidate_caught_up(&self, cand: NodeId, gate_slot: Option<Slot>) -> bool {
    match gate_slot {
      Some(req) => self.peer_committed.get(&cand).is_some_and(|&s| s >= req),
      None => self.peer_seen.contains(&cand),
    }
  }

  pub(super) fn has_uncommitted_work(&self) -> bool {
    !self.proposer_map.is_empty()
      || !self.unpersisted_slots.is_empty()
      || self.next_commit_slot != self.next_open_slot().0
      || self.durable_next_commit_slot != self.next_commit_slot
  }

  pub(super) fn is_reconfig_draining(&mut self) -> bool {
    let live_gate = self.committed_slot();
    let Some(reconf) = self.reconfig_state.as_mut() else {
      return false;
    };
    if reconf.stage != ReconfigStage::WaitingCatchup {
      return false;
    }
    let within_gap = reconf.candidate_li.iter().all(|&cand| match live_gate {
      Some(req) => self
        .peer_committed
        .get(&cand)
        .is_some_and(|&s| s.0.saturating_add(DRAIN_CATCHUP_GAP) >= req.0),
      None => self.peer_seen.contains(&cand),
    });
    if !within_gap {
      reconf.drain_deadline_tick = None;
      return false;
    }
    let budget = self
      .heartbeat_tick
      .saturating_mul(3)
      .saturating_add(self.retransmit_tick.saturating_mul(2))
      .max(6);
    let deadline = *reconf
      .drain_deadline_tick
      .get_or_insert_with(|| self.tick_now.saturating_add(budget));
    self.tick_now <= deadline
  }

  pub(super) fn has_uncommitted_config(&self) -> bool {
    let start = Slot(self.durable_next_commit_slot);
    if self
      .decided_map
      .range(start..)
      .any(|(_, p)| ConfigCmd::is_config_payload(p.payload()))
    {
      return true;
    }
    if self
      .register_map
      .iter()
      .any(|(&s, entry)| s >= start && entry.register.contains_config())
    {
      return true;
    }
    self
      .proposer_map
      .iter()
      .any(|(&s, p)| s >= start && p.is_config_proposal())
  }

  pub(super) fn create_slot_proposer(
    &mut self,
    slot: Slot,
    role: ProposerRole,
    value: Proposal,
  ) -> ConsensusResult<SlotProposer> {
    let shared = self.intern_proposal(value);
    self.create_slot_proposer_shared(slot, role, shared)
  }

  pub(super) fn create_slot_proposer_shared(
    &mut self,
    slot: Slot,
    role: ProposerRole,
    value: SharedProposal,
  ) -> ConsensusResult<SlotProposer> {
    let slot_cfg = self.config_at(slot);
    let cfg_epoch = slot_cfg.cfg_epoch;
    let spec = quorum_spec_for(slot_cfg);
    SlotProposer::new_shared_with_epoch(spec, cfg_epoch, role, value, &mut self.rng)
  }

  pub(super) fn validate_incoming_config_cmd(&self, slot: Slot, cmd: &ConfigCmd) -> bool {
    let slot_cfg = self.config_at(slot);
    if cmd.cfg_epoch() != slot_cfg.cfg_epoch.saturating_add(1) {
      return false;
    }
    match (cmd, &slot_cfg.phase) {
      (ConfigCmd::Joint { old_li, new_li, .. }, VoterPhase::Single { voter_li }) => {
        old_li == voter_li && new_li != voter_li
      }
      (
        ConfigCmd::Finalize { new_li, .. },
        VoterPhase::Joint {
          new_li: joint_new, ..
        },
      ) => new_li == joint_new,
      _ => false,
    }
  }

  // A higher-step reply may already have replaced the proposer's working
  // payload. Only the pending stage identifies the original configuration slot.
  pub(super) fn on_config_slot_lost(&mut self, lost: Slot, competing_config: bool) {
    let Some(pending) = &mut self.reconfig_state else {
      return;
    };
    let next = match pending.stage {
      ReconfigStage::JointInFlight { slot } if slot == lost => ReconfigStage::WaitingCatchup,
      ReconfigStage::FinalizeInFlight { slot } if slot == lost => ReconfigStage::JointCommitted,
      _ => return,
    };
    if competing_config {
      self.reconfig_state = None;
    } else {
      pending.stage = next;
      pending.drain_deadline_tick = None;
    }
  }

  pub(super) fn try_drive_reconfig(&mut self, out: &mut Vec<Action>) {
    if self.fenced || self.pending_install_through.is_some() {
      return;
    }
    let Some(reconf) = self.reconfig_state.clone() else {
      if self.has_pending_effective_config()
        && self.committed_cfg.is_voter(self.self_id)
        && self.proposer_map.is_empty()
        && self.unpersisted_slots.is_empty()
      {
        let eff = self.latest_cfg().effective_slot;
        if self.committed_cfg.preferred_leader() == Some(self.self_id) {
          self.pending_cfg_idle = None;
          self.drive_reconfig_padding(eff, out);
        } else {
          let frontier = self.durable_next_commit_slot;
          let threshold = self.retransmit_tick.saturating_mul(2);
          let idle_ticks = match self.pending_cfg_idle {
            Some((f, since)) if f == frontier => self.tick_now.saturating_sub(since),
            _ => {
              self.pending_cfg_idle = Some((frontier, self.tick_now));
              0
            }
          };
          if idle_ticks >= threshold {
            self.pending_cfg_idle = None;
            self.drive_reconfig_padding(eff, out);
          }
        }
      } else {
        self.pending_cfg_idle = None;
      }
      return;
    };
    self.pending_cfg_idle = None;
    match reconf.stage {
      ReconfigStage::WaitingCatchup => {
        if !self.committed_cfg.is_voter(self.self_id)
          || self.committed_cfg.is_joint()
          || self.has_pending_effective_config()
        {
          return;
        }
        let live_gate = self.committed_slot();
        let all_ready = reconf
          .candidate_li
          .iter()
          .all(|&cand| self.is_candidate_caught_up(cand, live_gate));
        if !all_ready || self.has_uncommitted_work() {
          return;
        }
        let VoterPhase::Single { voter_li: old_li } = &self.committed_cfg.phase else {
          return;
        };
        let cmd = ConfigCmd::Joint {
          cfg_epoch: self.committed_cfg.cfg_epoch.saturating_add(1),
          old_li: old_li.clone(),
          new_li: reconf.target_li,
        };
        let Ok(slot) = self.submit_config_cmd(cmd, out) else {
          out.extend(self.fence());
          return;
        };
        if let Some(st) = &mut self.reconfig_state {
          st.stage = ReconfigStage::JointInFlight { slot };
        }
      }
      ReconfigStage::JointInFlight { .. } => {}
      ReconfigStage::JointWaitingEffective { effective_slot } => {
        self.drive_reconfig_padding(effective_slot, out);
      }
      ReconfigStage::JointCommitted => {
        if !reconf.auto_finalize || self.has_pending_effective_config() {
          return;
        }
        let VoterPhase::Joint { new_li, .. } = &self.committed_cfg.phase else {
          return;
        };
        if !self.committed_cfg.is_voter(self.self_id) || self.has_uncommitted_work() {
          return;
        }
        let cmd = ConfigCmd::Finalize {
          cfg_epoch: self.committed_cfg.cfg_epoch.saturating_add(1),
          new_li: new_li.clone(),
        };
        let Ok(slot) = self.submit_config_cmd(cmd, out) else {
          out.extend(self.fence());
          return;
        };
        if let Some(st) = &mut self.reconfig_state {
          st.stage = ReconfigStage::FinalizeInFlight { slot };
        }
      }
      ReconfigStage::FinalizeInFlight { .. } => {}
      ReconfigStage::FinalizeWaitingEffective { effective_slot } => {
        self.drive_reconfig_padding(effective_slot, out);
      }
    }
  }

  fn drive_reconfig_padding(&mut self, effective_slot: Slot, out: &mut Vec<Action>) {
    if self.fenced
      || self.pending_install_through.is_some()
      || self.durable_next_commit_slot >= effective_slot.0
    {
      return;
    }
    let start = self.next_open_slot().0;
    let end = effective_slot
      .0
      .min(self.next_commit_slot.saturating_add(MAX_PIPELINE_GAP));
    if start >= end {
      return;
    }
    let mut buf = StepBuf::new(self.next_commit_slot);
    let noop_payload = ConfigCmd::encode_noop();
    let mut launched = false;
    for raw in start..end {
      let slot = Slot(raw);
      if !self.config_at(slot).is_voter(self.self_id) {
        break;
      }
      let Some(next_seq) = self.next_seq.checked_add(1) else {
        out.extend(self.fence());
        return;
      };
      let seq = self.next_seq;
      let role = self.proposer_role_for_slot(slot);
      let key = ValueKey {
        origin: self.self_id,
        incarnation: self.incarnation,
        seq,
      };
      let value = Proposal {
        priority: 0,
        key,
        payload: noop_payload.clone(),
      };
      let Ok(proposer) = self.create_slot_proposer(slot, role, value) else {
        out.extend(self.fence());
        return;
      };
      self.next_seq = next_seq;
      self.note_known_slot(slot);
      self.proposer_map.insert(slot, proposer);
      self.drive_proposer_local(slot, &mut buf);
      launched = true;
    }
    if launched {
      if !self.incarnation_persisted {
        buf
          .dur_rec
          .push(PersistRecord::Incarnation(self.incarnation));
      }
      buf.dur_rec.push(PersistRecord::Seq {
        next_seq: self.next_seq,
      });
    }
    self.flush_step_buf(buf, out);
  }

  fn submit_config_cmd(&mut self, cmd: ConfigCmd, out: &mut Vec<Action>) -> ConsensusResult<Slot> {
    self
      .launch_local_proposer(cmd.encode(), false, out)
      .map(|(slot, _)| slot)
  }

  pub(super) fn apply_committed_config_cmd(
    &mut self,
    slot: Slot,
    cmd: ConfigCmd,
  ) -> ConsensusResult<Option<VoterConfig>> {
    let effective_slot = Slot(slot.0.saturating_add(CFG_LAG));
    if cmd.cfg_epoch() <= self.latest_cfg().cfg_epoch {
      return Ok(None);
    }
    let next_cfg = cmd.into_voter_config(effective_slot);
    next_cfg.validate()?;
    self.schedule_committed_cfg(next_cfg.clone());
    Ok(Some(next_cfg))
  }

  pub(super) fn schedule_committed_cfg(&mut self, next_cfg: VoterConfig) {
    if next_cfg.cfg_epoch <= self.latest_cfg().cfg_epoch {
      return;
    }
    self.cfg_history.push(next_cfg.clone());
    if let Some(reconf) = &mut self.reconfig_state {
      let clear = match (&reconf.stage, &next_cfg.phase) {
        (_, VoterPhase::Single { voter_li }) if *voter_li == reconf.target_li => {
          reconf.stage = ReconfigStage::FinalizeWaitingEffective {
            effective_slot: next_cfg.effective_slot,
          };
          false
        }
        (
          ReconfigStage::WaitingCatchup | ReconfigStage::JointInFlight { .. },
          VoterPhase::Joint { new_li, .. },
        ) if *new_li == reconf.target_li => {
          reconf.stage = ReconfigStage::JointWaitingEffective {
            effective_slot: next_cfg.effective_slot,
          };
          false
        }
        _ => true,
      };
      if clear {
        self.reconfig_state = None;
      }
    }
  }

  pub(super) fn activate_effective_cfgs(&mut self) -> Option<VoterConfig> {
    let horizon = Slot(self.durable_next_commit_slot);
    let target = self
      .cfg_history
      .iter()
      .rfind(|cfg| cfg.effective_slot <= horizon)
      .cloned()?;
    if target.cfg_epoch <= self.committed_cfg.cfg_epoch {
      return None;
    }
    self.install_active_cfg(target.clone());
    Some(target)
  }

  pub(super) fn install_active_cfg(&mut self, active_cfg: VoterConfig) {
    if active_cfg.cfg_epoch <= self.committed_cfg.cfg_epoch {
      return;
    }
    self.committed_cfg = active_cfg;
    if self.latest_cfg().cfg_epoch < self.committed_cfg.cfg_epoch {
      self.cfg_history.push(self.committed_cfg.clone());
    }
    self.member_li = self.committed_cfg.voter_li();
    self.member_set.clear();
    for &id in &self.member_li {
      self.member_set.insert(id);
    }
    if let Some(leader) = self.committed_cfg.preferred_leader() {
      self.preferred_leader = leader;
    }
    self.learner_set.retain(|id| !self.member_set.contains(id));

    if !self.committed_cfg.is_voter(self.self_id) {
      self.reconfig_state = None;
      self.learner_set.clear();
      return;
    }

    if let Some(reconf) = &mut self.reconfig_state {
      let clear = match (&reconf.stage, &self.committed_cfg.phase) {
        (_, VoterPhase::Single { .. })
        | (ReconfigStage::WaitingCatchup, VoterPhase::Joint { .. }) => true,
        (
          ReconfigStage::JointInFlight { .. }
          | ReconfigStage::JointWaitingEffective { .. }
          | ReconfigStage::JointCommitted,
          VoterPhase::Joint { new_li, .. },
        ) => {
          if *new_li == reconf.target_li && reconf.auto_finalize {
            reconf.stage = ReconfigStage::JointCommitted;
            false
          } else {
            true
          }
        }
        (
          ReconfigStage::FinalizeInFlight { .. } | ReconfigStage::FinalizeWaitingEffective { .. },
          VoterPhase::Joint { .. },
        ) => false,
      };
      if clear {
        self.reconfig_state = None;
      }
    }
  }

  pub(super) fn prune_cfg_history_through(&mut self, through: Slot) {
    let keep_idx = self
      .cfg_history
      .partition_point(|cfg| cfg.effective_slot <= Slot(through.0.saturating_add(1)));
    if keep_idx > 1 {
      self.cfg_history.drain(..keep_idx - 1);
    }
  }

  pub(super) fn comm_peer_contains(&self, node: NodeId) -> bool {
    node != self.self_id
      && (self.member_set.contains(&node)
        || self.learner_set.contains(&node)
        || self.cfg_history.iter().any(|cfg| {
          cfg.effective_slot > Slot(self.durable_next_commit_slot) && cfg.is_voter(node)
        })
        || self
          .reconfig_state
          .as_ref()
          .is_some_and(|r| r.target_li.contains(&node)))
  }

  pub(super) fn broadcast_peer_li(&self, slot_cfg: &VoterConfig) -> Vec<NodeId> {
    self.collect_peer_li(slot_cfg.voter_li())
  }
}

pub(super) fn quorum_spec_for(cfg: &VoterConfig) -> QuorumSpec {
  match &cfg.phase {
    VoterPhase::Single { voter_li } => QuorumSpec::Single(voter_li.clone()),
    VoterPhase::Joint { old_li, new_li } => QuorumSpec::Joint {
      old_li: old_li.clone(),
      new_li: new_li.clone(),
    },
  }
}

impl ConfigCmd {
  pub(crate) const fn cfg_epoch(&self) -> u64 {
    match self {
      Self::Joint { cfg_epoch, .. } | Self::Finalize { cfg_epoch, .. } => *cfg_epoch,
    }
  }
}
