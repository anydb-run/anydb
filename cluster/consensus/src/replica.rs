//! Sans-IO QuePaxa witness replica state machine.

use std::collections::BTreeMap;

use anydb_cluster_hash::NodeId;
use ihash::{HashSet, HashSetExt};

use crate::error::{ConsensusErr, ConsensusResult};
use crate::msg::{Envelope, Msg};
use crate::proposal::{FIRST_STEP, MAX_STEP, PriorityRng, Proposal, Slot, Step, ValueKey};
use crate::proposer::{Progress, ProposerRole, Reply, SlotProposer};
use crate::register::Register;

/// Maximum witness group size enforced during configuration validation.
pub const MAX_WITNESS_MEMBER: usize = 15;

/// Configuration for a single witness [`Replica`].
#[derive(Debug, Clone)]
pub struct ConsensusCfg {
  /// Identifier of the local replica.
  pub self_id: NodeId,
  /// Complete witness member list (sorted internally; 1..=15 unique nodes).
  pub member_li: Vec<NodeId>,
  /// Logical ticks between retransmitting unanswered `RecordReq` messages.
  pub retransmit_tick: u64,
  /// Logical ticks between liveness heartbeats.
  pub heartbeat_tick: u64,
  /// Maximum allowed proposal payload length in bytes.
  pub max_payload_byte: usize,
}

/// Compacted application snapshot marker for catch-up installation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
  /// Highest log slot covered by this snapshot (inclusive).
  pub through_slot: Slot,
  /// Opaque serialized state machine bytes.
  pub state_byte: Vec<u8>,
}

/// External event fed into [`Replica::step`].
#[derive(Debug, Clone)]
pub enum Input {
  /// Incoming network envelope from a peer.
  Msg(Envelope),
  /// One discrete scheduler tick.
  Tick,
  /// Local request to replicate an opaque command payload.
  Propose {
    /// Command bytes to replicate.
    payload: Vec<u8>,
  },
  /// Application snapshot fetched from a peer after [`Action::NeedSnapshot`].
  InstallSnapshot(Snapshot),
}

/// External side effect emitted by [`Replica::step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
  /// Send an addressed message over the caller's transport.
  Send(Envelope),
  /// Apply a contiguously decided slot to the local state machine.
  Commit {
    /// Committed slot index.
    slot: Slot,
    /// Globally unique value key.
    key: ValueKey,
    /// Agreed command payload.
    payload: Vec<u8>,
  },
  /// Fetch a peer's snapshot covering at least `through` and pass it to [`Input::InstallSnapshot`].
  NeedSnapshot {
    /// Peer holding a newer snapshot.
    peer: NodeId,
    /// Minimum snapshot coverage slot.
    through: Slot,
  },
}

/// Pure Sans-IO witness group replica driven exclusively by [`Replica::step`].
#[derive(Debug)]
pub struct Replica {
  self_id: NodeId,
  member_li: Vec<NodeId>,
  member_set: HashSet<NodeId>,
  preferred_leader: NodeId,
  retransmit_tick: u64,
  heartbeat_tick: u64,
  max_payload_byte: usize,
  rng: PriorityRng,
  next_seq: u64,
  tick_now: u64,
  next_commit_slot: u64,
  snap_through: Option<Slot>,
  registers: BTreeMap<Slot, Register>,
  proposers: BTreeMap<Slot, SlotProposer>,
  decided: BTreeMap<Slot, Proposal>,
  fast_path_count: u64,
  fenced: bool,
}

impl Replica {
  /// Validates `cfg` and constructs a fresh witness replica.
  pub fn new(cfg: ConsensusCfg) -> ConsensusResult<Self> {
    if cfg.retransmit_tick == 0 || cfg.heartbeat_tick == 0 || cfg.max_payload_byte == 0 {
      return Err(ConsensusErr::InvalidConfig);
    }
    if cfg.member_li.is_empty() || cfg.member_li.len() > MAX_WITNESS_MEMBER {
      return Err(ConsensusErr::InvalidMemberSet);
    }
    let mut member_li = cfg.member_li;
    member_li.sort_unstable();
    let mut member_set = HashSet::with_capacity(member_li.len());
    for &id in &member_li {
      if !member_set.insert(id) {
        return Err(ConsensusErr::InvalidMemberSet);
      }
    }
    if !member_set.contains(&cfg.self_id) {
      return Err(ConsensusErr::InvalidMemberSet);
    }
    let preferred_leader = member_li[0];
    Ok(Self {
      self_id: cfg.self_id,
      member_li,
      member_set,
      preferred_leader,
      retransmit_tick: cfg.retransmit_tick,
      heartbeat_tick: cfg.heartbeat_tick,
      max_payload_byte: cfg.max_payload_byte,
      rng: PriorityRng::new(cfg.self_id),
      next_seq: 1,
      tick_now: 0,
      next_commit_slot: 0,
      snap_through: None,
      registers: BTreeMap::new(),
      proposers: BTreeMap::new(),
      decided: BTreeMap::new(),
      fast_path_count: 0,
      fenced: false,
    })
  }

  /// Returns this replica's identifier.
  #[inline]
  pub const fn self_id(&self) -> NodeId {
    self.self_id
  }

  /// Returns the majority quorum size.
  #[inline]
  pub const fn quorum(&self) -> usize {
    self.member_li.len() / 2 + 1
  }

  /// Returns the deterministic preferred leader for round-1 fast path.
  #[inline]
  pub const fn preferred_leader(&self) -> NodeId {
    self.preferred_leader
  }

  /// Returns the next slot index to emit as [`Action::Commit`].
  #[inline]
  pub const fn next_commit_slot(&self) -> Slot {
    Slot(self.next_commit_slot)
  }

  /// Returns the highest contiguously committed slot, if any.
  #[inline]
  pub const fn committed_slot(&self) -> Option<Slot> {
    if self.next_commit_slot == 0 {
      None
    } else {
      Some(Slot(self.next_commit_slot - 1))
    }
  }

  /// Returns the highest compacted snapshot slot, if any.
  #[inline]
  pub const fn snap_through(&self) -> Option<Slot> {
    self.snap_through
  }

  /// Returns the number of slots decided on the round-1 leader fast path.
  #[inline]
  pub const fn fast_path_count(&self) -> u64 {
    self.fast_path_count
  }

  /// Records a snapshot through `slot`, pruning older log and register entries.
  pub fn compact_through(&mut self, slot: Slot, state_byte: Vec<u8>) -> ConsensusResult<Snapshot> {
    if slot.0 >= self.next_commit_slot {
      return Err(ConsensusErr::UncommittedCompact {
        slot,
        next_commit: Slot(self.next_commit_slot),
      });
    }
    if self.snap_through.is_none_or(|prev| slot > prev) {
      self.snap_through = Some(slot);
      self.prune_through(slot);
    }
    Ok(Snapshot {
      through_slot: slot,
      state_byte,
    })
  }

  /// Processes one external event and returns ordered side effects to execute.
  pub fn step(&mut self, input: Input) -> ConsensusResult<Vec<Action>> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    match input {
      Input::Msg(env) => self.on_env(env, &mut out),
      Input::Tick => self.on_tick(&mut out),
      Input::Propose { payload } => self.on_propose(payload, &mut out)?,
      Input::InstallSnapshot(snap) => self.on_install_snapshot(snap, &mut out)?,
    }
    Ok(out)
  }

  fn next_open_slot(&self) -> Slot {
    let mut next = self.next_commit_slot;
    if let Some((&last_decided, _)) = self.decided.last_key_value() {
      next = next.max(last_decided.0.saturating_add(1));
    }
    if let Some((&last_prop, _)) = self.proposers.last_key_value() {
      next = next.max(last_prop.0.saturating_add(1));
    }
    Slot(next)
  }

  fn on_propose(&mut self, payload: Vec<u8>, out: &mut Vec<Action>) -> ConsensusResult<()> {
    if payload.len() > self.max_payload_byte {
      return Err(ConsensusErr::PayloadTooLarge {
        len: payload.len(),
        max: self.max_payload_byte,
      });
    }
    let slot = self.next_open_slot();
    let seq = self.next_seq;
    self.next_seq = self.next_seq.saturating_add(1);
    let role = if self.self_id == self.preferred_leader {
      ProposerRole::Leader
    } else {
      ProposerRole::Follower
    };
    let value = Proposal {
      priority: 0,
      key: ValueKey {
        origin: self.self_id,
        seq,
      },
      payload,
    };
    let proposer = SlotProposer::new(self.member_li.clone(), role, value, &mut self.rng);
    self.proposers.insert(slot, proposer);
    self.drive_proposer_local(slot, out);
    Ok(())
  }

  fn drive_proposer_local(&mut self, slot: Slot, out: &mut Vec<Action>) {
    // Bound loop to guard against degenerate step progression.
    for _ in 0..64 {
      let Some((req_step, self_req)) = self.proposers.get(&slot).and_then(|p| {
        p.request_for(self.self_id)
          .cloned()
          .map(|req| (p.step(), req))
      }) else {
        break;
      };
      let reg = self.registers.entry(slot).or_default();
      reg.record(req_step, self_req);
      let summary = reg.summary();
      let reply = Reply {
        req_step,
        step: summary.step,
        first: summary.first,
        prev_agg: summary.prev_agg,
      };
      let progress = match self.proposers.get_mut(&slot) {
        Some(p) => p.on_reply(self.self_id, reply, &mut self.rng),
        None => break,
      };
      match progress {
        Progress::Waiting => {
          self.emit_pending_reqs(slot, out);
          break;
        }
        Progress::Advanced => {
          continue;
        }
        Progress::Decided(chosen) => {
          self.finish_decision(slot, chosen, true, out);
          break;
        }
      }
    }
  }

  fn emit_pending_reqs(&self, slot: Slot, out: &mut Vec<Action>) {
    let Some(proposer) = self.proposers.get(&slot) else {
      return;
    };
    let step = proposer.step();
    for (peer, prop) in proposer.pending_requests() {
      if peer == self.self_id {
        continue;
      }
      out.push(Action::Send(Envelope {
        from: self.self_id,
        to: peer,
        msg: Msg::RecordReq {
          slot,
          step,
          proposal: prop.clone(),
        },
      }));
    }
  }

  fn finish_decision(
    &mut self,
    slot: Slot,
    proposal: Proposal,
    local_leader_check: bool,
    out: &mut Vec<Action>,
  ) {
    let was_first_step = self
      .proposers
      .get(&slot)
      .is_some_and(|p| p.step() == FIRST_STEP);
    self.proposers.remove(&slot);
    if self.snap_through.is_some_and(|s| slot <= s) {
      return;
    }
    let is_new = !self.decided.contains_key(&slot);
    if is_new {
      if local_leader_check && was_first_step && self.self_id == self.preferred_leader {
        self.fast_path_count = self.fast_path_count.saturating_add(1);
      }
      self.decided.insert(slot, proposal.clone());
      for &peer in &self.member_li {
        if peer == self.self_id {
          continue;
        }
        out.push(Action::Send(Envelope {
          from: self.self_id,
          to: peer,
          msg: Msg::Decided {
            slot,
            proposal: proposal.clone(),
          },
        }));
      }
    }
    self.drain_commits(out);
  }

  fn drain_commits(&mut self, out: &mut Vec<Action>) {
    while let Some(prop) = self.decided.get(&Slot(self.next_commit_slot)) {
      let slot = Slot(self.next_commit_slot);
      self.next_commit_slot = self.next_commit_slot.saturating_add(1);
      out.push(Action::Commit {
        slot,
        key: prop.key,
        payload: prop.payload.clone(),
      });
    }
  }

  fn on_env(&mut self, env: Envelope, out: &mut Vec<Action>) {
    if !self.member_set.contains(&env.from) || env.to != self.self_id {
      return;
    }
    match env.msg {
      Msg::RecordReq {
        slot,
        step,
        proposal,
      } => self.on_record_req(env.from, slot, step, proposal, out),
      Msg::RecordReply {
        slot,
        req_step,
        summary,
      } => {
        let reply = Reply {
          req_step,
          step: summary.step,
          first: summary.first,
          prev_agg: summary.prev_agg,
        };
        self.on_record_reply(env.from, slot, reply, out);
      }
      Msg::Decided { slot, proposal } => {
        self.finish_decision(slot, proposal, false, out);
      }
      Msg::CatchUpReq { from_slot } => self.on_catch_up_req(env.from, from_slot, out),
      Msg::CatchUpReply {
        entry_li,
        snap_slot,
      } => self.on_catch_up_reply(env.from, entry_li, snap_slot, out),
      Msg::Heartbeat {
        sender,
        committed_slot,
      } => {
        if sender == env.from
          && let Some(peer_slot) = committed_slot
          && peer_slot.0 >= self.next_commit_slot
        {
          out.push(Action::Send(Envelope {
            from: self.self_id,
            to: env.from,
            msg: Msg::CatchUpReq {
              from_slot: Slot(self.next_commit_slot),
            },
          }));
        }
      }
    }
  }

  fn on_record_req(
    &mut self,
    from: NodeId,
    slot: Slot,
    step: Step,
    proposal: Proposal,
    out: &mut Vec<Action>,
  ) {
    if let Some(decided) = self.decided.get(&slot) {
      out.push(Action::Send(Envelope {
        from: self.self_id,
        to: from,
        msg: Msg::Decided {
          slot,
          proposal: decided.clone(),
        },
      }));
      return;
    }
    if self.snap_through.is_some_and(|s| slot <= s) {
      out.push(Action::Send(Envelope {
        from: self.self_id,
        to: from,
        msg: Msg::CatchUpReply {
          entry_li: Vec::new(),
          snap_slot: self.snap_through,
        },
      }));
      return;
    }
    if step > MAX_STEP || proposal.payload.len() > self.max_payload_byte {
      return;
    }
    let reg = self.registers.entry(slot).or_default();
    reg.record(step, proposal);
    let summary = reg.summary();
    out.push(Action::Send(Envelope {
      from: self.self_id,
      to: from,
      msg: Msg::RecordReply {
        slot,
        req_step: step,
        summary,
      },
    }));
  }

  fn on_record_reply(&mut self, from: NodeId, slot: Slot, reply: Reply, out: &mut Vec<Action>) {
    let progress = match self.proposers.get_mut(&slot) {
      Some(p) => p.on_reply(from, reply, &mut self.rng),
      None => return,
    };
    match progress {
      Progress::Waiting => {}
      Progress::Advanced => {
        self.drive_proposer_local(slot, out);
      }
      Progress::Decided(chosen) => {
        self.finish_decision(slot, chosen, true, out);
      }
    }
  }

  fn on_catch_up_req(&self, from: NodeId, from_slot: Slot, out: &mut Vec<Action>) {
    if self.snap_through.is_some_and(|s| from_slot <= s) {
      out.push(Action::Send(Envelope {
        from: self.self_id,
        to: from,
        msg: Msg::CatchUpReply {
          entry_li: Vec::new(),
          snap_slot: self.snap_through,
        },
      }));
      return;
    }
    let entry_li: Vec<(Slot, Proposal)> = self
      .decided
      .range(from_slot..)
      .map(|(&s, p)| (s, p.clone()))
      .collect();
    if entry_li.is_empty() {
      return;
    }
    out.push(Action::Send(Envelope {
      from: self.self_id,
      to: from,
      msg: Msg::CatchUpReply {
        entry_li,
        snap_slot: None,
      },
    }));
  }

  fn on_catch_up_reply(
    &mut self,
    from: NodeId,
    entry_li: Vec<(Slot, Proposal)>,
    snap_slot: Option<Slot>,
    out: &mut Vec<Action>,
  ) {
    if let Some(through) = snap_slot
      && through.0 >= self.next_commit_slot
    {
      out.push(Action::NeedSnapshot {
        peer: from,
        through,
      });
      return;
    }
    for (slot, prop) in entry_li {
      if self.snap_through.is_some_and(|s| slot <= s) {
        continue;
      }
      self.proposers.remove(&slot);
      self.decided.entry(slot).or_insert(prop);
    }
    self.drain_commits(out);
  }

  fn on_tick(&mut self, out: &mut Vec<Action>) {
    self.tick_now = self.tick_now.saturating_add(1);
    if self.tick_now.is_multiple_of(self.retransmit_tick) {
      let slot_li: Vec<Slot> = self.proposers.keys().copied().collect();
      for slot in slot_li {
        self.emit_pending_reqs(slot, out);
      }
    }
    if self.tick_now.is_multiple_of(self.heartbeat_tick)
      && let Some(committed) = self.committed_slot()
    {
      for &peer in &self.member_li {
        if peer == self.self_id {
          continue;
        }
        out.push(Action::Send(Envelope {
          from: self.self_id,
          to: peer,
          msg: Msg::Heartbeat {
            sender: self.self_id,
            committed_slot: Some(committed),
          },
        }));
      }
    }
  }

  fn on_install_snapshot(&mut self, snap: Snapshot, out: &mut Vec<Action>) -> ConsensusResult<()> {
    if snap.through_slot.0 < self.next_commit_slot {
      return Err(ConsensusErr::StaleSnapshot {
        snap_slot: snap.through_slot,
        local_slot: Slot(self.next_commit_slot),
      });
    }
    self.snap_through = Some(snap.through_slot);
    self.next_commit_slot = snap.through_slot.0.saturating_add(1);
    self.prune_through(snap.through_slot);
    self.drain_commits(out);
    Ok(())
  }

  fn prune_through(&mut self, through: Slot) {
    self.decided.retain(|&s, _| s > through);
    self.registers.retain(|&s, _| s > through);
    self.proposers.retain(|&s, _| s > through);
  }
}
