//! Per-slot QuePaxa proposer state machine (Algorithm 4).

use anydb_cluster_hash::NodeId;

use crate::proposal::{FIRST_STEP, LEADER_PRIORITY, MAX_STEP, PriorityRng, Proposal, Step};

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

/// Whether a proposer may use [`LEADER_PRIORITY`] at [`FIRST_STEP`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProposerRole {
  /// Preferred leader for the slot.
  Leader,
  /// Non-leader proposer using randomized priorities.
  Follower,
}

/// Stateless-on-disk proposer driving one log slot to a decision.
#[derive(Debug, Clone)]
pub struct SlotProposer {
  peers: Vec<NodeId>,
  quorum: usize,
  role: ProposerRole,
  step: Step,
  working: Proposal,
  sent: Vec<Proposal>,
  replies: Vec<Option<Reply>>,
  reply_count: usize,
  decided: Option<Proposal>,
}

impl SlotProposer {
  /// Creates a proposer at round 1, phase 0 for `peers` (sorted, deduplicated).
  pub fn new(
    peers: Vec<NodeId>,
    role: ProposerRole,
    value: Proposal,
    rng: &mut PriorityRng,
  ) -> Self {
    let quorum = peers.len() / 2 + 1;
    let n = peers.len();
    let working = Proposal {
      priority: LEADER_PRIORITY,
      ..value
    };
    let mut proposer = Self {
      peers,
      quorum,
      role,
      step: FIRST_STEP,
      working,
      sent: Vec::with_capacity(n),
      replies: vec![None; n],
      reply_count: 0,
      decided: None,
    };
    proposer.prepare(rng);
    proposer
  }

  /// Returns the proposer's current step.
  #[inline]
  pub const fn step(&self) -> Step {
    self.step
  }

  /// Returns the request prepared for recorder `peer` at the current step.
  pub fn request_for(&self, peer: NodeId) -> Option<&Proposal> {
    let idx = self.peer_index(peer)?;
    self.sent.get(idx)
  }

  /// Iterates over unanswered `(peer, proposal)` requests at the current step.
  pub fn pending_requests(&self) -> impl Iterator<Item = (NodeId, &Proposal)> {
    self
      .peers
      .iter()
      .zip(&self.sent)
      .enumerate()
      .filter(|(i, _)| self.replies.get(*i).is_some_and(Option::is_none))
      .map(|(_, (peer, prop))| (*peer, prop))
  }

  fn peer_index(&self, peer: NodeId) -> Option<usize> {
    self.peers.iter().position(|&p| p == peer)
  }

  fn prepare(&mut self, rng: &mut PriorityRng) {
    let is_leader = self.role == ProposerRole::Leader;
    let randomize = self.step.is_multiple_of(4) && (self.step > FIRST_STEP || !is_leader);
    self.sent.clear();
    self.sent.resize(self.peers.len(), self.working.clone());
    if randomize {
      for prop in &mut self.sent {
        prop.priority = rng.next_priority();
      }
    }
    self.replies.fill(None);
    self.reply_count = 0;
  }

  fn advance(&mut self, step: Step, rng: &mut PriorityRng) -> Progress {
    if step > MAX_STEP {
      return Progress::Waiting;
    }
    self.step = step;
    self.prepare(rng);
    Progress::Advanced
  }

  /// Consumes one recorder reply and advances the proposer state machine.
  pub fn on_reply(&mut self, from: NodeId, reply: Reply, rng: &mut PriorityRng) -> Progress {
    let Some(idx) = self.peer_index(from) else {
      return Progress::Waiting;
    };
    if self.decided.is_some() || reply.req_step != self.step {
      return Progress::Waiting;
    }
    if reply.step > self.step {
      let Some(first) = reply.first else {
        return Progress::Waiting;
      };
      self.working = first;
      return self.advance(reply.step, rng);
    }
    if reply.step < self.step {
      return Progress::Waiting;
    }
    if let Some(slot) = self.replies.get_mut(idx)
      && slot.replace(reply).is_none()
    {
      self.reply_count += 1;
    }
    if self.reply_count < self.quorum {
      return Progress::Waiting;
    }
    let best_first = self
      .replies
      .iter()
      .flatten()
      .filter_map(|r| r.first.as_ref())
      .max()
      .cloned();
    let best_agg = self
      .replies
      .iter()
      .flatten()
      .filter_map(|r| r.prev_agg.as_ref())
      .max()
      .cloned();
    match self.step % 4 {
      0 => {
        let fast_path = self.step == FIRST_STEP
          && self.role == ProposerRole::Leader
          && self.replies.iter().flatten().all(|r| {
            r.first
              .as_ref()
              .is_some_and(|f| f.priority == LEADER_PRIORITY && f.key == self.working.key)
          });
        if fast_path {
          let chosen = self.working.clone();
          self.decided = Some(chosen.clone());
          return Progress::Decided(chosen);
        }
        if let Some(best) = best_first {
          self.working = best;
        }
      }
      2 => {
        if best_agg.as_ref() == Some(&self.working) {
          let chosen = self.working.clone();
          self.decided = Some(chosen.clone());
          return Progress::Decided(chosen);
        }
      }
      3 => {
        if let Some(best) = best_agg {
          self.working = best;
        }
      }
      _ => {}
    }
    match self.step.checked_add(1) {
      Some(next) => self.advance(next, rng),
      None => Progress::Waiting,
    }
  }
}
