//! Per-slot QuePaxa proposer state machine (Algorithm 4).

use core::cmp::Ordering;
use std::rc::Rc;

use memento_hash::NodeId;

use crate::{
  config::{ConfigCmd, VoterConfig, VoterPhase, union_node_li},
  error::{ConsensusErr, ConsensusResult},
  proposal::{
    FIRST_STEP, LEADER_PRIORITY, MAX_STEP, PriorityRng, Proposal, SharedProposal, Step, ValueKey,
  },
};

const MAX_PROPOSER_PEERS: usize = 64;
const FLAG_LEADER: u8 = 1 << 0;
const FLAG_RANDOMIZED: u8 = 1 << 1;
const FLAG_FAST_PATH_OK: u8 = 1 << 2;
const FLAG_DECIDED: u8 = 1 << 3;

/// Recorder answer paired with the request step it answered.
#[derive(Debug, Clone)]
pub struct Reply {
  /// Step of the proposer request being answered.
  pub req_step: Step,
  /// Recorder's current step.
  pub step: Step,
  /// Recorder's first value at `step`.
  pub first: Option<Proposal>,
  /// Recorder's previous-step aggregate.
  pub prev_agg: Option<Proposal>,
}

/// Transition reported by [`SlotProposer::on_reply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
  /// Waiting for more replies in the current step.
  Waiting,
  /// Moved to a higher step; send unanswered requests to peers.
  Advanced,
  /// Reached consensus on the contained proposal.
  Decided(Proposal),
}

/// Zero-clone internal transition reported by [`SlotProposer::on_reply_shared`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SharedProgress {
  /// Waiting for more replies in the current step.
  Waiting,
  /// Moved to a higher step; send unanswered requests to peers.
  Advanced,
  /// Reached consensus on the reference-counted proposal.
  Decided(SharedProposal),
}

/// Quorum rule governing a single [`SlotProposer`] instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumSpec {
  /// Standard single-set majority quorum over sorted unique `peer_li`.
  Single(Vec<NodeId>),
  /// Intersecting dual-majority quorum over `old_li` and `new_li`.
  Joint {
    /// Outgoing voter set (sorted, deduplicated).
    old_li: Vec<NodeId>,
    /// Incoming voter set (sorted, deduplicated).
    new_li: Vec<NodeId>,
  },
}

impl From<&[NodeId]> for QuorumSpec {
  fn from(src: &[NodeId]) -> Self {
    Self::Single(src.to_vec())
  }
}

impl From<&Vec<NodeId>> for QuorumSpec {
  fn from(src: &Vec<NodeId>) -> Self {
    Self::Single(src.clone())
  }
}

impl From<Vec<NodeId>> for QuorumSpec {
  fn from(src: Vec<NodeId>) -> Self {
    Self::Single(src)
  }
}

/// Whether a proposer may use [`LEADER_PRIORITY`] at [`FIRST_STEP`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposerRole {
  /// Preferred leader for the slot.
  Leader,
  /// Non-leader proposer using randomized priorities.
  Follower,
}

fn normalize_peer_group(mut peers: Vec<NodeId>) -> Vec<NodeId> {
  peers.sort_unstable();
  peers.dedup();
  peers
}

/// Computes the `u64` bitmask of `group` inside sorted unique `all_peers` in `O(|all| + |group|)`.
fn build_group_mask(all_peers: &[NodeId], group: &[NodeId]) -> u64 {
  let mut mask = 0u64;
  let mut gi = 0usize;
  for (idx, &id) in all_peers.iter().enumerate() {
    while gi < group.len() && group[gi] < id {
      gi += 1;
    }
    if gi < group.len() && group[gi] == id {
      mask |= 1u64 << idx;
      gi += 1;
    }
  }
  mask
}

/// Shared immutable voter membership and quorum masks referenced by active [`SlotProposer`]s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VoterView {
  pub(crate) cfg_epoch: u64,
  peers: Box<[NodeId]>,
  old_mask: u64,
  new_mask: u64,
  old_quorum: u8,
  new_quorum: u8,
}

impl VoterView {
  pub(crate) fn from_config(cfg: &VoterConfig) -> ConsensusResult<Self> {
    match &cfg.phase {
      VoterPhase::Single { voter_li } => Self::build_single(voter_li.clone(), cfg.cfg_epoch),
      VoterPhase::Joint { old_li, new_li } => {
        Self::build_joint(old_li.clone(), new_li.clone(), cfg.cfg_epoch)
      }
    }
  }

  fn from_spec(spec: QuorumSpec, cfg_epoch: u64) -> ConsensusResult<Self> {
    match spec {
      QuorumSpec::Single(peer_li) => Self::build_single(normalize_peer_group(peer_li), cfg_epoch),
      QuorumSpec::Joint { old_li, new_li } => Self::build_joint(
        normalize_peer_group(old_li),
        normalize_peer_group(new_li),
        cfg_epoch,
      ),
    }
  }

  fn build_single(sorted: Vec<NodeId>, cfg_epoch: u64) -> ConsensusResult<Self> {
    let n = sorted.len();
    if n == 0 || n > MAX_PROPOSER_PEERS {
      return Err(ConsensusErr::InvalidMemberSet);
    }
    let old_quorum = (n / 2 + 1) as u8;
    let old_mask = if n == MAX_PROPOSER_PEERS {
      u64::MAX
    } else {
      (1u64 << n) - 1
    };
    Ok(Self {
      cfg_epoch,
      peers: sorted.into_boxed_slice(),
      old_mask,
      new_mask: 0,
      old_quorum,
      new_quorum: 0,
    })
  }

  fn build_joint(
    old_sorted: Vec<NodeId>,
    new_sorted: Vec<NodeId>,
    cfg_epoch: u64,
  ) -> ConsensusResult<Self> {
    let all = union_node_li(&old_sorted, &new_sorted);
    let n = all.len();
    if n == 0 || n > MAX_PROPOSER_PEERS {
      return Err(ConsensusErr::InvalidMemberSet);
    }
    let old_quorum = (old_sorted.len() / 2 + 1) as u8;
    let new_quorum = (new_sorted.len() / 2 + 1) as u8;
    let old_mask = build_group_mask(&all, &old_sorted);
    let new_mask = build_group_mask(&all, &new_sorted);
    Ok(Self {
      cfg_epoch,
      peers: all.into_boxed_slice(),
      old_mask,
      new_mask,
      old_quorum,
      new_quorum,
    })
  }
}

/// Compact stateless-on-disk proposer driving one log slot to a decision.
#[derive(Debug, Clone)]
pub struct SlotProposer {
  view: Rc<VoterView>,
  prio_seed: u64,
  reply_mask: u64,
  own_key: ValueKey,
  working: SharedProposal,
  best_cand: Option<SharedProposal>,
  step: Step,
  flags: u8,
}

impl SlotProposer {
  /// Creates a proposer at round 1, phase 0 for `spec`.
  ///
  /// # Errors
  ///
  /// Returns [`ConsensusErr::InvalidMemberSet`] when the voter union is empty or exceeds 64 members.
  pub fn new(
    spec: impl Into<QuorumSpec>,
    role: ProposerRole,
    value: Proposal,
    rng: &mut PriorityRng,
  ) -> ConsensusResult<Self> {
    Self::new_with_epoch(spec, 0, role, value, rng)
  }

  /// Creates a proposer tagged with `cfg_epoch` at round 1, phase 0.
  ///
  /// # Errors
  ///
  /// Returns [`ConsensusErr::InvalidMemberSet`] when the combined voter union is empty or exceeds 64 members.
  pub fn new_with_epoch(
    spec: impl Into<QuorumSpec>,
    cfg_epoch: u64,
    role: ProposerRole,
    value: Proposal,
    rng: &mut PriorityRng,
  ) -> ConsensusResult<Self> {
    Self::new_shared_with_epoch(
      spec,
      cfg_epoch,
      role,
      SharedProposal::from_proposal(value),
      rng,
    )
  }

  /// Creates a zero-clone proposer tagged with `cfg_epoch` from a [`SharedProposal`].
  ///
  /// # Errors
  ///
  /// Returns [`ConsensusErr::InvalidMemberSet`] when the combined voter union is empty or exceeds 64 members.
  pub fn new_shared_with_epoch(
    spec: impl Into<QuorumSpec>,
    cfg_epoch: u64,
    role: ProposerRole,
    value: SharedProposal,
    rng: &mut PriorityRng,
  ) -> ConsensusResult<Self> {
    let view = Rc::new(VoterView::from_spec(spec.into(), cfg_epoch)?);
    Ok(Self::new_with_view(view, role, value, rng))
  }

  /// Creates a zero-clone proposer reusing a shared [`VoterView`].
  pub(crate) fn new_with_view(
    view: Rc<VoterView>,
    role: ProposerRole,
    value: SharedProposal,
    rng: &mut PriorityRng,
  ) -> Self {
    let own_key = value.key;
    let working = value.with_priority(LEADER_PRIORITY);
    let flags = if role == ProposerRole::Leader {
      FLAG_LEADER
    } else {
      0
    };
    let mut proposer = Self {
      view,
      prio_seed: 0,
      reply_mask: 0,
      own_key,
      working,
      best_cand: None,
      step: FIRST_STEP,
      flags,
    };
    proposer.prepare(rng);
    proposer
  }

  #[inline]
  const fn has_flag(&self, flag: u8) -> bool {
    (self.flags & flag) != 0
  }

  #[inline]
  fn set_flag(&mut self, flag: u8, on: bool) {
    if on {
      self.flags |= flag;
    } else {
      self.flags &= !flag;
    }
  }

  /// Returns the voter configuration epoch governing this proposer.
  #[inline]
  pub fn cfg_epoch(&self) -> u64 {
    self.view.cfg_epoch
  }

  /// Returns `true` when the working proposal encodes a consensus reconfiguration command.
  #[inline]
  pub(crate) fn is_config_proposal(&self) -> bool {
    ConfigCmd::is_config_payload(self.working.payload())
  }

  /// Returns a shared handle to the current working proposal without copying payload bytes.
  #[inline]
  pub fn working_shared(&self) -> &SharedProposal {
    &self.working
  }

  #[inline]
  fn peer_slice(&self) -> &[NodeId] {
    &self.view.peers
  }

  #[inline]
  fn quorum_satisfied(&self) -> bool {
    let old_ok = (self.reply_mask & self.view.old_mask).count_ones() as u8 >= self.view.old_quorum;
    if !old_ok {
      return false;
    }
    if self.view.new_quorum == 0 {
      return true;
    }
    (self.reply_mask & self.view.new_mask).count_ones() as u8 >= self.view.new_quorum
  }

  /// Returns the proposer's current step.
  #[inline]
  pub const fn step(&self) -> Step {
    self.step
  }

  /// Returns the unique key of the original local proposal driven by this proposer.
  #[inline]
  pub const fn own_key(&self) -> ValueKey {
    self.own_key
  }

  /// Returns the zero-clone shared request prepared for recorder `peer` at the current step.
  pub fn request_shared_for(&self, peer: NodeId) -> Option<SharedProposal> {
    let idx = self.peer_index(peer)?;
    self.shared_for_idx(idx)
  }

  /// Returns the request prepared for recorder `peer` at the current step.
  pub fn request_for(&self, peer: NodeId) -> Option<Proposal> {
    self.request_shared_for(peer).map(|p| p.to_proposal())
  }

  /// Iterates over unanswered `(peer, proposal)` requests at the current step.
  pub fn pending_req(&self) -> impl Iterator<Item = (NodeId, Proposal)> + '_ {
    self
      .peer_slice()
      .iter()
      .enumerate()
      .filter(|(i, _)| (self.reply_mask & (1u64 << i)) == 0)
      .filter_map(|(i, &peer)| {
        self
          .shared_for_idx(i)
          .map(|prop| (peer, prop.to_proposal()))
      })
  }

  #[inline]
  fn shared_for_idx(&self, idx: usize) -> Option<SharedProposal> {
    if idx >= self.view.peers.len() {
      return None;
    }
    let priority = if self.has_flag(FLAG_RANDOMIZED) {
      PriorityRng::priority_at(self.prio_seed, idx)
    } else {
      self.working.priority
    };
    Some(self.working.with_priority(priority))
  }

  #[inline]
  fn peer_index(&self, peer: NodeId) -> Option<usize> {
    self.peer_slice().binary_search(&peer).ok()
  }

  fn prepare(&mut self, rng: &mut PriorityRng) {
    let is_leader = self.has_flag(FLAG_LEADER);
    let randomize = self.step.is_multiple_of(4) && (self.step > FIRST_STEP || !is_leader);
    self.set_flag(FLAG_RANDOMIZED, randomize);
    if randomize {
      self.prio_seed = rng.next_seed_and_advance(self.view.peers.len());
    }
    self.reply_mask = 0;
    self.set_flag(FLAG_FAST_PATH_OK, self.step == FIRST_STEP && is_leader);
    self.best_cand = None;
  }

  fn advance(&mut self, step: Step, rng: &mut PriorityRng) -> SharedProgress {
    if step > MAX_STEP {
      return SharedProgress::Waiting;
    }
    self.step = step;
    self.prepare(rng);
    SharedProgress::Advanced
  }

  #[inline]
  fn update_best(&mut self, cand: Option<Proposal>) {
    if let Some(prop) = cand {
      let shared = self.intern_or_wrap(prop);
      if self.best_cand.as_ref().is_none_or(|cur| shared > *cur) {
        self.best_cand = Some(shared);
      }
    }
  }

  #[inline]
  fn intern_or_wrap(&self, prop: Proposal) -> SharedProposal {
    if prop.key == self.working.key {
      return self.working.with_priority(prop.priority);
    }
    if let Some(cur) = &self.best_cand
      && prop.key == cur.key
    {
      return cur.with_priority(prop.priority);
    }
    SharedProposal::from_proposal(prop)
  }

  /// Consumes one recorder reply and advances the proposer state machine.
  pub fn on_reply(&mut self, from: NodeId, reply: Reply, rng: &mut PriorityRng) -> Progress {
    match self.on_reply_shared(from, reply, rng) {
      SharedProgress::Waiting => Progress::Waiting,
      SharedProgress::Advanced => Progress::Advanced,
      SharedProgress::Decided(chosen) => Progress::Decided(chosen.to_proposal()),
    }
  }

  /// Consumes one recorder reply and advances the proposer state machine without cloning decided payload bytes.
  pub fn on_reply_shared(
    &mut self,
    from: NodeId,
    reply: Reply,
    rng: &mut PriorityRng,
  ) -> SharedProgress {
    let Some(idx) = self.peer_index(from) else {
      return SharedProgress::Waiting;
    };
    if self.has_flag(FLAG_DECIDED) || reply.req_step != self.step {
      return SharedProgress::Waiting;
    }
    match reply.step.cmp(&self.step) {
      Ordering::Greater => {
        if reply.step > MAX_STEP {
          return SharedProgress::Waiting;
        }
        let Some(first) = reply.first else {
          return SharedProgress::Waiting;
        };
        self.working = self.intern_or_wrap(first);
        return self.advance(reply.step, rng);
      }
      Ordering::Less => return SharedProgress::Waiting,
      Ordering::Equal => {}
    }
    let bit = 1u64 << idx;
    if (self.reply_mask & bit) != 0 {
      return SharedProgress::Waiting;
    }
    self.reply_mask |= bit;
    let phase = self.step % 4;
    if self.step == FIRST_STEP && self.has_flag(FLAG_LEADER) {
      let is_fast = reply
        .first
        .as_ref()
        .is_some_and(|f| f.priority == LEADER_PRIORITY && f.key == self.working.key);
      if !is_fast {
        self.set_flag(FLAG_FAST_PATH_OK, false);
      }
    }
    if phase == 0 {
      self.update_best(reply.first);
    }
    if phase == 2 || phase == 3 {
      self.update_best(reply.prev_agg);
    }
    if !self.quorum_satisfied() {
      return SharedProgress::Waiting;
    }
    match phase {
      0 => {
        if self.step == FIRST_STEP && self.has_flag(FLAG_LEADER) && self.has_flag(FLAG_FAST_PATH_OK)
        {
          self.set_flag(FLAG_DECIDED, true);
          return SharedProgress::Decided(self.working.clone());
        }
        if let Some(best) = self.best_cand.take() {
          self.working = best;
        }
      }
      2 => {
        if self.best_cand.as_ref() == Some(&self.working) {
          self.set_flag(FLAG_DECIDED, true);
          return SharedProgress::Decided(self.working.clone());
        }
      }
      3 => {
        if let Some(best) = self.best_cand.take() {
          self.working = best;
        }
      }
      _ => {}
    }
    match self.step.checked_add(1) {
      Some(next) => self.advance(next, rng),
      None => SharedProgress::Waiting,
    }
  }
}
