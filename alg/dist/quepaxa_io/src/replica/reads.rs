//! Slotless linearizable read-barrier state machine for [`Replica`].

use core::{cell::Cell, iter::once, mem::take};
use std::collections::{BTreeMap, BTreeSet};

use ihash::{HashSet, HashSetExt};
use memento_hash::NodeId;

use super::{Replica, types::Action};
use crate::{
  config::VoterPhase,
  error::{ConsensusErr, ConsensusResult},
  msg::{Envelope, Msg},
  proposal::Slot,
};

/// Monotonic identifier assigned to one slotless read barrier round.
pub type ReadId = u64;

/// Quorum probe broadcast to voters during a slotless read barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadReq {
  /// Unique read barrier identifier allocated by the coordinator.
  pub read_id: ReadId,
  /// Coordinator's startup incarnation when this read barrier was created.
  pub reader_incarnation: u64,
  /// Sender's current `next_commit_slot` watermark at barrier creation.
  pub min_committed: Slot,
  /// Sender's committed configuration epoch when the barrier started.
  pub cfg_epoch: u64,
}

/// Voter response carrying its local high-water slot frontier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReadReply {
  /// Matching read barrier identifier from [`ReadReq`].
  pub read_id: ReadId,
  /// Echoed coordinator startup incarnation from [`ReadReq`].
  pub reader_incarnation: u64,
  /// Responder's local high-water mark (`max(next_commit_slot, max_known_slot + 1)`).
  pub high_water: Slot,
}

/// Sans-IO output event emitted by slotless read-barrier transitions on [`Replica`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadAction {
  /// Send a slotless [`ReadReq`] probe to `to`.
  SendReq {
    /// Destination peer voter.
    to: NodeId,
    /// Read probe payload.
    req: ReadReq,
  },
  /// Send a slotless [`ReadReply`] back to the read coordinator `to`.
  SendReply {
    /// Coordinator node identifier.
    to: NodeId,
    /// Local high-water reply.
    reply: ReadReply,
  },
  /// Read barrier `read_id` reached quorum and local durability caught up through `high_water`.
  Ready {
    /// Completed read barrier identifier.
    read_id: ReadId,
    /// Minimum durable `next_commit_slot` witnessed across the read quorum.
    high_water: Slot,
  },
  /// Pending read barrier `read_id` failed because the replica was fenced.
  Failed {
    /// Aborted read barrier identifier.
    read_id: ReadId,
    /// Failure cause.
    reason: ConsensusErr,
  },
}

#[derive(Debug, Clone)]
struct ReadRound {
  /// Probe identifier sent in [`ReadReq`] and matched by [`ReadReply`].
  probe_id: ReadId,
  /// Reads delivered together once this round reaches quorum.
  reads: BTreeSet<ReadId>,
  /// Shared high-water watermark observed across this round.
  k: Slot,
  /// Configuration epoch boundary used to build [`Self::member_sets`].
  since_epoch: u64,
  /// Cached quorum member sets shared by every read in this round.
  member_sets: Vec<Vec<NodeId>>,
  /// Configuration snapshot signature used to detect reconfiguration.
  cfg_sig: (u64, u64, usize, u64),
  /// Voters that already answered this round.
  replied: HashSet<NodeId>,
  /// Voters already probed for this round.
  asked: HashSet<NodeId>,
  /// Highest high-water frontier reported by each voter in this round.
  peer_high_water: BTreeMap<NodeId, Slot>,
  /// `(next_commit_slot, high_water)` last requested immediately on `Msg::ReadReply`.
  catchup_frontier: Option<(u64, Slot)>,
  /// Round-robin cursor across eligible catch-up responders on retransmit ticks.
  catchup_cursor: usize,
  /// Representative probe request shared by all voters in this round.
  req: ReadReq,
}

/// Maximum retained completed read-barrier outcomes when callers only use `poll_read_barriers`.
const MAX_FINISHED_READS: usize = 4096;

/// Tracks active slotless read barriers inside [`Replica`].
#[derive(Debug, Default)]
pub(super) struct ReadsState {
  next_read_id: ReadId,
  /// Reads waiting for the next round; new arrivals never share the in-flight round.
  queued: BTreeSet<ReadId>,
  /// Round currently probing voters, if any.
  round: Option<ReadRound>,
  finished: BTreeMap<ReadId, ConsensusResult<Slot>>,
  /// Outcomes produced internally by durable progress, awaiting caller polling.
  signals: BTreeMap<ReadId, ReadAction>,
  /// Monotonic count of recorded finished outcomes for event-driven wakeup checks.
  finished_seq: u64,
  /// Number of member-set constructions performed so far.
  member_set_builds: Cell<u64>,
  /// Number of pending read items touched by round bookkeeping.
  pending_visits: Cell<u64>,
}

impl ReadsState {
  #[inline]
  pub(super) fn alloc_id(&mut self) -> ReadId {
    let id = self.next_read_id;
    self.next_read_id = self.next_read_id.wrapping_add(1);
    id
  }

  #[inline]
  pub(super) fn len(&self) -> usize {
    self.queued.len() + self.round.as_ref().map_or(0, |round| round.reads.len())
  }

  #[inline]
  pub(super) fn cancel(&mut self, read_id: ReadId) -> bool {
    self.finished.remove(&read_id);
    self.signals.remove(&read_id);
    let mut removed = self.queued.remove(&read_id);
    let mut clear_round = false;
    if let Some(round) = &mut self.round
      && round.reads.remove(&read_id)
    {
      removed = true;
      clear_round = round.reads.is_empty();
    }
    if clear_round {
      self.round = None;
    }
    removed
  }

  #[inline]
  pub(super) fn record_finished(&mut self, read_id: ReadId, outcome: ConsensusResult<Slot>) {
    while self.finished.len() >= MAX_FINISHED_READS {
      let Some((old_id, _)) = self.finished.pop_first() else {
        break;
      };
      self.signals.remove(&old_id);
    }
    self.finished.insert(read_id, outcome);
    self.finished_seq = self.finished_seq.wrapping_add(1);
  }

  #[inline]
  pub(super) fn bump_finished_seq(&mut self) {
    self.finished_seq = self.finished_seq.wrapping_add(1);
  }

  #[inline]
  pub(super) fn take_result(&mut self, read_id: ReadId) -> Option<ConsensusResult<Slot>> {
    self.finished.remove(&read_id)
  }

  #[inline]
  fn note_member_set_build(&self) {
    self
      .member_set_builds
      .set(self.member_set_builds.get().saturating_add(1));
  }

  #[inline]
  fn note_pending_visits(&self, count: u64) {
    self
      .pending_visits
      .set(self.pending_visits.get().saturating_add(count));
  }
}

impl Replica {
  /// Converts a read-barrier transition into an outbound peer envelope.
  #[must_use]
  pub fn read_action_envelope(&self, action: ReadAction) -> Option<Envelope> {
    match action {
      ReadAction::SendReq { to, req } => Some(Envelope {
        from: self.self_id,
        to,
        msg: Msg::ReadReq {
          read_id: req.read_id,
          reader_incarnation: req.reader_incarnation,
          min_committed: req.min_committed,
          cfg_epoch: req.cfg_epoch,
        },
      }),
      ReadAction::SendReply { to, reply } => Some(Envelope {
        from: self.self_id,
        to,
        msg: Msg::ReadReply {
          read_id: reply.read_id,
          reader_incarnation: reply.reader_incarnation,
          high_water: reply.high_water,
        },
      }),
      ReadAction::Ready { .. } | ReadAction::Failed { .. } => None,
    }
  }

  /// Consumes the completed outcome of a read barrier previously started on this replica.
  pub fn take_read_barrier_result(&mut self, read_id: ReadId) -> Option<ConsensusResult<Slot>> {
    self.reads.signals.remove(&read_id);
    self.reads.take_result(read_id)
  }

  /// Re-emits probes for the in-flight read round or starts a queued round.
  pub fn retransmit_read_barriers(&mut self) -> Vec<ReadAction> {
    let mut act_li = Vec::new();
    if self.fenced {
      return act_li;
    }
    if self.reads.round.is_none() {
      if !self.reads.queued.is_empty() {
        self.pump_read_rounds(&mut act_li);
      }
      if self.reads.round.is_none() || !act_li.is_empty() {
        return act_li;
      }
    }
    self.refresh_read_round_members(&mut act_li);
    let Some(round) = &self.reads.round else {
      return act_li;
    };
    let mut targets: Vec<NodeId> = round
      .member_sets
      .iter()
      .flatten()
      .copied()
      .filter(|id| *id != self.self_id && !round.replied.contains(id))
      .collect();
    targets.sort_unstable();
    targets.dedup();
    let sent: HashSet<NodeId> = act_li
      .iter()
      .filter_map(|action| match action {
        ReadAction::SendReq { to, .. } => Some(*to),
        _ => None,
      })
      .collect();
    for to in targets {
      if !sent.contains(&to) {
        act_li.push(ReadAction::SendReq { to, req: round.req });
      }
    }
    act_li
  }

  /// Returns the local high-water slot frontier without allocating any WAL slot.
  #[inline]
  #[must_use]
  pub fn high_water(&self) -> Slot {
    self.next_open_slot()
  }

  /// Returns every voter group spanning configurations at or above `since_epoch`.
  ///
  /// Both sides of any `Joint` configuration are emitted as separate voter groups so
  /// read-barrier quorums intersect across membership transitions.
  #[must_use]
  pub fn read_member_sets(&self, since_epoch: u64) -> Vec<Vec<NodeId>> {
    self.reads.note_member_set_build();
    let mut sets: Vec<Vec<NodeId>> = Vec::new();
    let mut push_unique = |group: Vec<NodeId>| {
      if !group.is_empty() && !sets.iter().any(|existing| existing == &group) {
        sets.push(group);
      }
    };
    for cfg in self
      .cfg_history
      .iter()
      .filter(|cfg| cfg.cfg_epoch >= since_epoch)
      .chain(once(&self.committed_cfg))
    {
      match &cfg.phase {
        VoterPhase::Single { voter_li } => push_unique(voter_li.clone()),
        VoterPhase::Joint { old_li, new_li } => {
          push_unique(old_li.clone());
          push_unique(new_li.clone());
        }
      }
    }
    sets
  }

  /// Starts a slotless quorum read barrier without allocating a log slot or WAL entry.
  ///
  /// Returns the assigned [`ReadId`] and immediate [`ReadAction`] transitions (which already
  /// include [`ReadAction::Ready`] on a settled single-voter replica). Reads arriving while a
  /// round is already probing voters queue for the next round without rescanning membership.
  ///
  /// # Errors
  ///
  /// Returns [`ConsensusErr::Fenced`] if fenced or [`ConsensusErr::NotVoter`] if not a voter.
  pub fn begin_read_barrier(&mut self) -> ConsensusResult<(ReadId, Vec<ReadAction>)> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    if !self.committed_cfg.is_voter(self.self_id) {
      return Err(ConsensusErr::NotVoter(self.self_id));
    }
    let read_id = self.reads.alloc_id();
    self.reads.queued.insert(read_id);
    self.reads.note_pending_visits(1);
    let mut act_li = Vec::new();
    if self.reads.round.is_none() {
      self.pump_read_rounds(&mut act_li);
    }
    Ok((read_id, act_li))
  }

  /// Handles an incoming slotless [`ReadReq`] from `from` and returns the local high-water reply.
  #[must_use]
  pub fn on_read_req(&self, from: NodeId, req: ReadReq) -> Option<ReadAction> {
    if self.fenced || from == self.self_id {
      return None;
    }
    let known = self.comm_peer_contains(from) || self.config_at(req.min_committed).is_voter(from);
    if !known {
      return None;
    }
    Some(ReadAction::SendReply {
      to: from,
      reply: ReadReply {
        read_id: req.read_id,
        reader_incarnation: req.reader_incarnation,
        high_water: self.high_water(),
      },
    })
  }

  /// Incorporates a voter's [`ReadReply`] into the in-flight round and returns new transitions.
  pub fn on_read_reply(&mut self, from: NodeId, reply: ReadReply) -> Vec<ReadAction> {
    if self.fenced {
      return Vec::new();
    }
    if reply.reader_incarnation != self.incarnation {
      return Vec::new();
    }
    let matches_round = self.reads.round.as_ref().is_some_and(|round| {
      round.probe_id == reply.read_id && round.req.reader_incarnation == reply.reader_incarnation
    });
    if !matches_round {
      return Vec::new();
    }
    let mut act_li = Vec::new();
    self.refresh_read_round_members(&mut act_li);
    let in_quorum = self
      .reads
      .round
      .as_ref()
      .is_some_and(|round| round.member_sets.iter().any(|group| group.contains(&from)));
    if !in_quorum {
      return act_li;
    }
    if let Some(round) = &mut self.reads.round {
      round.replied.insert(from);
      round.asked.insert(from);
      if from != self.self_id {
        round
          .peer_high_water
          .entry(from)
          .and_modify(|hw| *hw = (*hw).max(reply.high_water))
          .or_insert(reply.high_water);
      }
      if reply.high_water > round.k {
        round.k = reply.high_water;
      }
    }
    self.pump_read_rounds(&mut act_li);
    act_li
  }

  /// Re-checks the in-flight slotless read round after durable commit progress or fencing.
  pub fn poll_read_barriers(&mut self) -> Vec<ReadAction> {
    let mut act_li: Vec<ReadAction> = take(&mut self.reads.signals).into_values().collect();
    if !self.fenced {
      self.pump_read_rounds(&mut act_li);
    }
    act_li
  }

  /// Cancels an active slotless read barrier, returning `true` if it was pending.
  pub fn cancel_read_barrier(&mut self, read_id: ReadId) -> bool {
    self.reads.cancel(read_id)
  }

  /// Cancels a read barrier and returns transitions needed to advance queued rounds.
  pub fn cancel_read_barrier_with_actions(&mut self, read_id: ReadId) -> (bool, Vec<ReadAction>) {
    let removed = self.reads.cancel(read_id);
    let mut act_li = Vec::new();
    if removed && !self.fenced {
      self.pump_read_rounds(&mut act_li);
    }
    (removed, act_li)
  }

  /// Returns the count of pending slotless read barriers.
  #[must_use]
  pub fn pending_read_barrier_count(&self) -> usize {
    self.reads.len()
  }

  /// Returns `(member_set_builds, pending_read_visits)` for slotless read barriers.
  #[must_use]
  pub fn read_barrier_work_stats(&self) -> (u64, u64) {
    (
      self.reads.member_set_builds.get(),
      self.reads.pending_visits.get(),
    )
  }

  /// Returns a monotonic sequence advanced whenever a read-barrier outcome is recorded.
  #[must_use]
  pub fn read_barrier_finished_seq(&self) -> u64 {
    self.reads.finished_seq
  }

  pub(super) fn fence_pending_reads(&mut self) -> Vec<ReadAction> {
    if self.reads.len() == 0 {
      return Vec::new();
    }
    let mut ids: Vec<ReadId> = take(&mut self.reads.queued).into_iter().collect();
    if let Some(round) = self.reads.round.take() {
      ids.extend(round.reads);
    }
    ids.sort_unstable();
    for &read_id in &ids {
      self
        .reads
        .record_finished(read_id, Err(ConsensusErr::Fenced));
    }
    ids
      .into_iter()
      .map(|read_id| ReadAction::Failed {
        read_id,
        reason: ConsensusErr::Fenced,
      })
      .collect()
  }

  /// Converts internal read transitions into replica actions and retains host-visible signals.
  pub(super) fn emit_internal_read_actions(
    &mut self,
    act_li: Vec<ReadAction>,
    out: &mut Vec<Action>,
  ) {
    for act in act_li {
      match act {
        ReadAction::SendReq { .. } | ReadAction::SendReply { .. } => {
          if let Some(env) = self.read_action_envelope(act) {
            out.push(Action::Send(env));
          }
        }
        ReadAction::Ready { read_id, .. } | ReadAction::Failed { read_id, .. } => {
          self.reads.signals.insert(read_id, act);
        }
      }
    }
  }

  fn read_cfg_signature(&self) -> (u64, u64, usize, u64) {
    (
      self.committed_cfg.cfg_epoch,
      self.latest_cfg().cfg_epoch,
      self.cfg_history.len(),
      self.cfg_history.first().map_or(0, |cfg| cfg.cfg_epoch),
    )
  }

  fn start_next_read_round(&mut self, out: &mut Vec<ReadAction>) {
    let reads = take(&mut self.reads.queued);
    let Some(&probe_id) = reads.iter().next() else {
      return;
    };
    self.reads.note_pending_visits(1);
    let k = self.high_water();
    let since_epoch = self.committed_cfg.cfg_epoch;
    let member_sets = self.read_member_sets(since_epoch);
    let cfg_sig = self.read_cfg_signature();
    let req = ReadReq {
      read_id: probe_id,
      reader_incarnation: self.incarnation,
      min_committed: Slot(self.next_commit_slot),
      cfg_epoch: self.committed_cfg.cfg_epoch,
    };
    let mut replied = HashSet::with_capacity(4);
    replied.insert(self.self_id);
    let mut targets: Vec<NodeId> = member_sets
      .iter()
      .flatten()
      .copied()
      .filter(|&id| id != self.self_id)
      .collect();
    targets.sort_unstable();
    targets.dedup();
    let mut asked = HashSet::with_capacity(targets.len());
    for to in &targets {
      asked.insert(*to);
    }
    for to in targets {
      out.push(ReadAction::SendReq { to, req });
    }
    self.reads.round = Some(ReadRound {
      probe_id,
      reads,
      k,
      since_epoch,
      member_sets,
      cfg_sig,
      replied,
      asked,
      peer_high_water: BTreeMap::new(),
      catchup_frontier: None,
      catchup_cursor: 0,
      req,
    });
  }

  pub(super) fn read_round_peer_ahead(&self, peer: NodeId, next_commit: u64) -> bool {
    self.reads.round.as_ref().is_some_and(|round| {
      round.k.0 > next_commit
        && round
          .peer_high_water
          .get(&peer)
          .is_some_and(|hw| hw.0 > next_commit)
    })
  }

  pub(super) fn maybe_emit_read_catchup_on_reply(
    &mut self,
    from: NodeId,
    reply: ReadReply,
    out: &mut Vec<Action>,
  ) {
    if self.fenced
      || self.pending_install_through.is_some()
      || from == self.self_id
      || reply.reader_incarnation != self.incarnation
      || !self.comm_peer_contains(from)
      || reply.high_water.0 <= self.next_commit_slot
    {
      return;
    }
    let Some(round) = &mut self.reads.round else {
      return;
    };
    if round.probe_id != reply.read_id || self.next_commit_slot >= round.k.0 {
      return;
    }
    if !round
      .peer_high_water
      .get(&from)
      .is_some_and(|hw| hw.0 > self.next_commit_slot)
    {
      return;
    }
    let already_covered = round
      .catchup_frontier
      .is_some_and(|(slot, hw)| slot >= self.next_commit_slot && hw >= reply.high_water);
    if already_covered {
      return;
    }
    round.catchup_frontier = Some((self.next_commit_slot, reply.high_water));
    round.catchup_cursor = round.catchup_cursor.wrapping_add(1);
    out.push(Action::Send(Envelope {
      from: self.self_id,
      to: from,
      msg: Msg::CatchUpReq {
        from_slot: Slot(self.next_commit_slot),
      },
    }));
  }

  pub(super) fn emit_read_round_catchup(&mut self, out: &mut Vec<Action>) {
    if self.fenced || self.pending_install_through.is_some() {
      return;
    }
    let Some(round) = &self.reads.round else {
      return;
    };
    let next_commit = self.next_commit_slot;
    let round_k = round.k;
    if next_commit >= round_k.0 {
      return;
    }
    let mut ranked: Vec<(bool, Slot, NodeId)> = round
      .peer_high_water
      .iter()
      .filter(|&(&id, &hw)| id != self.self_id && hw.0 > next_commit && self.comm_peer_contains(id))
      .map(|(&id, &hw)| (hw < round_k, hw, id))
      .collect();
    ranked.sort_unstable_by(|a, b| {
      a.0
        .cmp(&b.0)
        .then_with(|| b.1.cmp(&a.1))
        .then_with(|| a.2.cmp(&b.2))
    });
    let mut targets: Vec<NodeId> = ranked.into_iter().map(|(_, _, id)| id).collect();
    if targets.is_empty() {
      targets = self
        .peer_committed
        .iter()
        .filter(|&(&id, &ps)| {
          id != self.self_id && ps.0 >= next_commit && self.comm_peer_contains(id)
        })
        .map(|(&id, _)| id)
        .collect();
      targets.sort_unstable();
    }
    if targets.is_empty() {
      return;
    }
    let Some(round) = &mut self.reads.round else {
      return;
    };
    let idx = round.catchup_cursor % targets.len();
    round.catchup_cursor = round.catchup_cursor.wrapping_add(1);
    let to = targets[idx];
    out.push(Action::Send(Envelope {
      from: self.self_id,
      to,
      msg: Msg::CatchUpReq {
        from_slot: Slot(next_commit),
      },
    }));
  }

  pub(super) fn reset_stale_read_round(&mut self) {
    if let Some(round) = self.reads.round.take() {
      if round.req.reader_incarnation != self.incarnation {
        self.reads.queued.extend(round.reads);
      } else {
        self.reads.round = Some(round);
      }
    }
  }

  fn refresh_read_round_members(&mut self, out: &mut Vec<ReadAction>) {
    let cfg_sig = self.read_cfg_signature();
    let since_epoch = match &self.reads.round {
      Some(round) if round.cfg_sig != cfg_sig => round.since_epoch,
      _ => return,
    };
    let member_sets = self.read_member_sets(since_epoch);
    let req = self.reads.round.as_ref().map(|round| round.req);
    let self_id = self.self_id;
    let Some(round) = &mut self.reads.round else {
      return;
    };
    round.member_sets = member_sets;
    round.cfg_sig = cfg_sig;
    let Some(req) = req else {
      return;
    };
    let mut targets: Vec<NodeId> = round
      .member_sets
      .iter()
      .flatten()
      .copied()
      .filter(|id| *id != self_id && !round.asked.contains(id) && !round.replied.contains(id))
      .collect();
    targets.sort_unstable();
    targets.dedup();
    for to in targets {
      round.asked.insert(to);
      out.push(ReadAction::SendReq { to, req });
    }
  }

  pub(super) fn pump_read_rounds(&mut self, out: &mut Vec<ReadAction>) {
    if self.fenced {
      return;
    }
    loop {
      if self.reads.round.is_none() {
        if self.reads.queued.is_empty() {
          break;
        }
        self.start_next_read_round(out);
      }
      if self.reads.round.is_none() {
        break;
      }
      self.refresh_read_round_members(out);
      if self.pending_install_through.is_some() {
        break;
      }
      let ready = {
        let Some(round) = self.reads.round.as_ref() else {
          break;
        };
        if self.durable_next_commit_slot < round.k.0 {
          break;
        }
        round.member_sets.iter().all(|group| {
          let hits = group
            .iter()
            .filter(|id| round.replied.contains(*id))
            .count();
          hits > group.len() / 2
        })
      };
      if !ready {
        break;
      }
      let Some(round) = self.reads.round.take() else {
        break;
      };
      let high_water = round.k;
      self.reads.note_pending_visits(round.reads.len() as u64);
      for read_id in round.reads {
        self.reads.record_finished(read_id, Ok(high_water));
        out.push(ReadAction::Ready {
          read_id,
          high_water,
        });
      }
    }
  }
}
