//! Per-slot QuePaxa proposer state machine (Algorithm 4).

use core::cmp::Ordering;

use memento_hash::NodeId;

use crate::{
  config::{ConfigCmd, union_node_li},
  error::{ConsensusErr, ConsensusResult},
  proposal::{
    FIRST_STEP, LEADER_PRIORITY, MAX_STEP, PriorityRng, Proposal, SharedProposal, Step, ValueKey,
  },
};

const MAX_PROPOSER_PEERS: usize = 64;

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

/// Stateless-on-disk proposer driving one log slot to a decision.
#[derive(Debug, Clone)]
pub struct SlotProposer {
  peers: [NodeId; MAX_PROPOSER_PEERS],
  priorities: [u64; MAX_PROPOSER_PEERS],
  peer_len: u8,
  randomized: bool,
  cfg_epoch: u64,
  old_mask: u64,
  old_quorum: usize,
  new_mask: u64,
  new_quorum: usize,
  role: ProposerRole,
  step: Step,
  own_key: ValueKey,
  working: SharedProposal,
  reply_mask: u64,
  fast_path_ok: bool,
  best_first: Option<SharedProposal>,
  best_agg: Option<SharedProposal>,
  decided: bool,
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
    let spec = spec.into();
    let (all_peers, old_quorum, new_quorum, old_mask, new_mask) = match spec {
      QuorumSpec::Single(peer_li) => {
        let sorted = normalize_peer_group(peer_li);
        let n = sorted.len();
        if n == 0 || n > MAX_PROPOSER_PEERS {
          return Err(ConsensusErr::InvalidMemberSet);
        }
        let q = n / 2 + 1;
        let om = if n == MAX_PROPOSER_PEERS {
          u64::MAX
        } else {
          (1u64 << n) - 1
        };
        (sorted, q, 0, om, 0)
      }
      QuorumSpec::Joint { old_li, new_li } => {
        let old_sorted = normalize_peer_group(old_li);
        let new_sorted = normalize_peer_group(new_li);
        let all = union_node_li(&old_sorted, &new_sorted);
        let n = all.len();
        if n == 0 || n > MAX_PROPOSER_PEERS {
          return Err(ConsensusErr::InvalidMemberSet);
        }
        let oq = old_sorted.len() / 2 + 1;
        let nq = new_sorted.len() / 2 + 1;
        let om = build_group_mask(&all, &old_sorted);
        let nm = build_group_mask(&all, &new_sorted);
        (all, oq, nq, om, nm)
      }
    };
    let n = all_peers.len();
    let mut peers = [NodeId(0); MAX_PROPOSER_PEERS];
    peers[..n].copy_from_slice(&all_peers);
    let own_key = value.key;
    let working = value.with_priority(LEADER_PRIORITY);
    let mut proposer = Self {
      peers,
      priorities: [0; MAX_PROPOSER_PEERS],
      peer_len: n as u8,
      randomized: false,
      cfg_epoch,
      old_mask,
      old_quorum,
      new_mask,
      new_quorum,
      role,
      step: FIRST_STEP,
      own_key,
      working,
      reply_mask: 0,
      fast_path_ok: false,
      best_first: None,
      best_agg: None,
      decided: false,
    };
    proposer.prepare(rng);
    Ok(proposer)
  }

  /// Returns the voter configuration epoch governing this proposer.
  #[inline]
  pub const fn cfg_epoch(&self) -> u64 {
    self.cfg_epoch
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
    &self.peers[..usize::from(self.peer_len)]
  }

  #[inline]
  fn quorum_satisfied(&self) -> bool {
    let old_ok = (self.reply_mask & self.old_mask).count_ones() as usize >= self.old_quorum;
    if !old_ok {
      return false;
    }
    if self.new_quorum == 0 {
      return true;
    }
    (self.reply_mask & self.new_mask).count_ones() as usize >= self.new_quorum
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
    if idx >= usize::from(self.peer_len) {
      return None;
    }
    let priority = if self.randomized {
      self.priorities[idx]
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
    let is_leader = self.role == ProposerRole::Leader;
    let randomize = self.step.is_multiple_of(4) && (self.step > FIRST_STEP || !is_leader);
    self.randomized = randomize;
    if randomize {
      let n = usize::from(self.peer_len);
      for p in &mut self.priorities[..n] {
        *p = rng.next_priority();
      }
    }
    self.reply_mask = 0;
    self.fast_path_ok = self.step == FIRST_STEP && is_leader;
    self.best_first = None;
    self.best_agg = None;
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
  fn update_best_first(&mut self, cand: Option<Proposal>) {
    if let Some(prop) = cand {
      let shared = self.intern_or_wrap(prop);
      if self.best_first.as_ref().is_none_or(|cur| shared > *cur) {
        self.best_first = Some(shared);
      }
    }
  }

  #[inline]
  fn update_best_agg(&mut self, cand: Option<Proposal>) {
    if let Some(prop) = cand {
      let shared = self.intern_or_wrap(prop);
      if self.best_agg.as_ref().is_none_or(|cur| shared > *cur) {
        self.best_agg = Some(shared);
      }
    }
  }

  #[inline]
  fn intern_or_wrap(&self, prop: Proposal) -> SharedProposal {
    if prop.key == self.working.key {
      return self.working.with_priority(prop.priority);
    }
    if let Some(cur) = &self.best_first
      && prop.key == cur.key
    {
      return cur.with_priority(prop.priority);
    }
    if let Some(cur) = &self.best_agg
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
    if self.decided || reply.req_step != self.step {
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
    if self.step == FIRST_STEP && self.role == ProposerRole::Leader {
      let is_fast = reply
        .first
        .as_ref()
        .is_some_and(|f| f.priority == LEADER_PRIORITY && f.key == self.working.key);
      if !is_fast {
        self.fast_path_ok = false;
      }
    }
    if phase == 0 {
      self.update_best_first(reply.first);
    }
    if phase == 2 || phase == 3 {
      self.update_best_agg(reply.prev_agg);
    }
    if !self.quorum_satisfied() {
      return SharedProgress::Waiting;
    }
    match phase {
      0 => {
        if self.step == FIRST_STEP && self.role == ProposerRole::Leader && self.fast_path_ok {
          self.decided = true;
          return SharedProgress::Decided(self.working.clone());
        }
        if let Some(best) = self.best_first.take() {
          self.working = best;
        }
      }
      2 => {
        if self.best_agg.as_ref() == Some(&self.working) {
          self.decided = true;
          return SharedProgress::Decided(self.working.clone());
        }
      }
      3 => {
        if let Some(best) = self.best_agg.take() {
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
