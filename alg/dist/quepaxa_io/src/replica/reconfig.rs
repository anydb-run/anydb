//! Voter configuration tracking, catch-up gating, and log-persisted reconfiguration.

use std::rc::Rc;

use memento_hash::NodeId;

use super::{
  Replica,
  types::{Action, CFG_LAG, DrainState, MAX_PIPELINE_GAP, PendingReconfig, ReconfigStage, StepBuf},
};
use crate::{
  config::{ConfigCmd, VoterConfig, VoterPhase, normalize_voter_li},
  durable::PersistRecord,
  error::{ConsensusErr, ConsensusResult},
  msg::{Envelope, Msg},
  proposal::{Proposal, SharedBytes, SharedProposal, Slot, ValueKey},
  proposer::{ProposerRole, SlotProposer, VoterView},
};

const DRAIN_CATCHUP_GAP: u64 = 4;
const MAX_RECONFIG_PADDING_PER_STEP: u64 = 16;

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
      drain_state: DrainState::Idle,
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

  /// Cancels a pending reconfiguration while still waiting for candidate catch-up.
  pub fn cancel_reconfig(&mut self) -> ConsensusResult<bool> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let Some(reconf) = &self.reconfig_state else {
      return Ok(false);
    };
    if reconf.stage != ReconfigStage::WaitingCatchup {
      return Err(ConsensusErr::ReconfigInProgress);
    }
    self.reconfig_state = None;
    Ok(true)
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
      drain_state: DrainState::Idle,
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
    let cfg_epoch = self
      .committed_cfg
      .cfg_epoch
      .checked_add(1)
      .ok_or(ConsensusErr::InvalidConfig)?;
    let new_li = new_li.clone();
    let mut out = Vec::new();
    let slot = self.submit_config_cmd(
      ConfigCmd::Finalize {
        cfg_epoch,
        new_li: new_li.clone(),
      },
      &mut out,
    )?;
    self.reconfig_state = Some(PendingReconfig {
      target_li: new_li,
      candidate_li: Vec::new(),
      auto_finalize: false,
      stage: ReconfigStage::FinalizeInFlight { slot },
      drain_state: DrainState::Idle,
    });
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
      reconf.drain_state = DrainState::Idle;
      return false;
    }
    let budget = self
      .heartbeat_tick
      .saturating_mul(3)
      .saturating_add(self.retransmit_tick.saturating_mul(2))
      .max(6);
    match reconf.drain_state {
      DrainState::Idle => {
        reconf.drain_state = DrainState::Draining {
          until: self.tick_now.saturating_add(budget),
        };
        true
      }
      DrainState::Draining { until } => {
        if self.tick_now <= until {
          true
        } else {
          reconf.drain_state = DrainState::Cooldown {
            until: self.tick_now.saturating_add(budget),
          };
          false
        }
      }
      DrainState::Cooldown { until } => {
        if self.tick_now < until {
          false
        } else {
          reconf.drain_state = DrainState::Draining {
            until: self.tick_now.saturating_add(budget),
          };
          true
        }
      }
    }
  }

  pub(super) fn has_uncommitted_config(&self) -> bool {
    let start = Slot(self.durable_next_commit_slot);
    if self.has_decided_config_from(start) {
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
    let shared = self.intern_proposal(value)?;
    self.create_slot_proposer_shared(slot, role, shared)
  }

  pub(super) fn create_slot_proposer_shared(
    &mut self,
    slot: Slot,
    role: ProposerRole,
    value: SharedProposal,
  ) -> ConsensusResult<SlotProposer> {
    let slot_cfg = self.config_at(slot).clone();
    let view = self.voter_view_for_cfg(&slot_cfg)?;
    Ok(SlotProposer::new_with_view(
      view,
      role,
      value,
      &mut self.rng,
    ))
  }

  fn voter_view_for_cfg(&mut self, cfg: &VoterConfig) -> ConsensusResult<Rc<VoterView>> {
    if let Some(view) = self
      .voter_views
      .iter()
      .find(|v| v.cfg_epoch == cfg.cfg_epoch)
    {
      return Ok(Rc::clone(view));
    }
    let min_epoch = self
      .committed_cfg
      .cfg_epoch
      .min(self.cfg_history.first().map_or(0, |c| c.cfg_epoch));
    self.voter_views.retain(|v| v.cfg_epoch >= min_epoch);
    let view = Rc::new(VoterView::from_config(cfg)?);
    self.voter_views.push(Rc::clone(&view));
    Ok(view)
  }

  pub(super) fn validate_incoming_config_cmd(&self, slot: Slot, cmd: &ConfigCmd) -> bool {
    let slot_cfg = self.config_at(slot);
    let Some(expected_epoch) = slot_cfg.cfg_epoch.checked_add(1) else {
      return false;
    };
    if cmd.cfg_epoch() != expected_epoch {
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
      pending.drain_state = DrainState::Idle;
    }
  }

  fn drive_pending_effective_padding(&mut self, effective_slot: Slot, out: &mut Vec<Action>) {
    if !self.committed_cfg.is_voter(self.self_id)
      || !self.proposer_map.is_empty()
      || !self.unpersisted_slots.is_empty()
    {
      return;
    }
    if self.committed_cfg.preferred_leader() == Some(self.self_id) {
      self.pending_cfg_idle = None;
      self.drive_reconfig_padding(effective_slot, out);
      return;
    }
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
      self.drive_reconfig_padding(effective_slot, out);
    }
  }

  fn submit_driven_config(&mut self, cmd: ConfigCmd, out: &mut Vec<Action>) -> Option<Slot> {
    match self.submit_config_cmd(cmd, out) {
      Ok(slot) => Some(slot),
      Err(ConsensusErr::PipelineFull { .. } | ConsensusErr::ReconfigInProgress) => None,
      Err(_) => {
        out.extend(self.fence());
        None
      }
    }
  }

  pub(super) fn try_drive_reconfig(&mut self, out: &mut Vec<Action>) {
    if self.fenced || self.pending_install_through.is_some() {
      return;
    }
    let Some(reconf) = self.reconfig_state.clone() else {
      if self.has_pending_effective_config() {
        let eff = self.latest_cfg().effective_slot;
        self.drive_pending_effective_padding(eff, out);
      } else {
        self.pending_cfg_idle = None;
      }
      return;
    };
    match reconf.stage {
      ReconfigStage::WaitingCatchup => {
        self.pending_cfg_idle = None;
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
        let Some(cfg_epoch) = self.committed_cfg.cfg_epoch.checked_add(1) else {
          out.extend(self.fence());
          return;
        };
        let cmd = ConfigCmd::Joint {
          cfg_epoch,
          old_li: old_li.clone(),
          new_li: reconf.target_li,
        };
        if let Some(slot) = self.submit_driven_config(cmd, out)
          && let Some(st) = &mut self.reconfig_state
        {
          st.stage = ReconfigStage::JointInFlight { slot };
        }
      }
      ReconfigStage::JointInFlight { .. } => {
        self.pending_cfg_idle = None;
      }
      ReconfigStage::JointWaitingEffective { effective_slot } => {
        self.drive_pending_effective_padding(effective_slot, out);
      }
      ReconfigStage::JointCommitted => {
        self.pending_cfg_idle = None;
        if !reconf.auto_finalize || self.has_pending_effective_config() {
          return;
        }
        let VoterPhase::Joint { new_li, .. } = &self.committed_cfg.phase else {
          return;
        };
        if !self.committed_cfg.is_voter(self.self_id) || self.has_uncommitted_work() {
          return;
        }
        let Some(cfg_epoch) = self.committed_cfg.cfg_epoch.checked_add(1) else {
          out.extend(self.fence());
          return;
        };
        let cmd = ConfigCmd::Finalize {
          cfg_epoch,
          new_li: new_li.clone(),
        };
        if let Some(slot) = self.submit_driven_config(cmd, out)
          && let Some(st) = &mut self.reconfig_state
        {
          st.stage = ReconfigStage::FinalizeInFlight { slot };
        }
      }
      ReconfigStage::FinalizeInFlight { .. } => {
        self.pending_cfg_idle = None;
      }
      ReconfigStage::FinalizeWaitingEffective { effective_slot } => {
        self.drive_pending_effective_padding(effective_slot, out);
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
      .min(self.next_commit_slot.saturating_add(MAX_PIPELINE_GAP))
      .min(start.saturating_add(MAX_RECONFIG_PADDING_PER_STEP));
    if start >= end {
      return;
    }
    let mut buf = StepBuf::new(self.next_commit_slot);
    let noop_shared: SharedBytes = Rc::from(ConfigCmd::encode_noop());
    let mut launched = false;
    let mut fence_after = false;
    for raw in start..end {
      let slot = Slot(raw);
      if !self.config_at(slot).is_voter(self.self_id) {
        break;
      }
      let Some(next_seq) = self.next_seq.checked_add(1) else {
        fence_after = true;
        break;
      };
      let seq = self.next_seq;
      let role = self.proposer_role_for_slot(slot);
      let key = ValueKey {
        origin: self.self_id,
        incarnation: self.incarnation,
        seq,
      };
      let value = SharedProposal::new(0, key, Rc::clone(&noop_shared));
      let Ok(proposer) = self.create_slot_proposer_shared(slot, role, value) else {
        fence_after = true;
        break;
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
    if fence_after {
      out.extend(self.fence());
    }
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
      let leader_changed = self.preferred_leader != leader;
      self.preferred_leader = leader;
      if leader_changed {
        self.tuner.reset(1, self.tick_now);
      }
    }
    self.learner_set.retain(|id| !self.member_set.contains(id));

    if !self.committed_cfg.is_voter(self.self_id) {
      self.reconfig_state = None;
      self.learner_set.clear();
      self.tuner.reset(1, self.tick_now);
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
}

impl ConfigCmd {
  pub(crate) const fn cfg_epoch(&self) -> u64 {
    match self {
      Self::Joint { cfg_epoch, .. } | Self::Finalize { cfg_epoch, .. } => *cfg_epoch,
    }
  }
}
