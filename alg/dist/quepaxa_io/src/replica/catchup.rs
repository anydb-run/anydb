//! Catch-up replication, heartbeat progress emission, and periodic tick handlers for [`Replica`].

use memento_hash::NodeId;

use super::{
  Replica,
  types::{Action, StepBuf},
};
use crate::{
  msg::{Envelope, Msg},
  proposal::{Proposal, Slot},
};

const MAX_CATCHUP_REPLY_BYTES: usize = 256 * 1024;
const MAX_CATCHUP_REPLY_ENTRIES: usize = 256;

impl Replica {
  pub(super) fn on_catch_up_req(&self, from: NodeId, from_slot: Slot, out: &mut Vec<Action>) {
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
    let mut entry_li: Vec<(Slot, Proposal)> = Vec::new();
    let mut total_bytes = 0_usize;
    for (&s, p) in self.decided_map.range(from_slot..) {
      // Enforce persist-before-send across a contiguous committed prefix.
      if self.unpersisted_slots.contains_key(&s) {
        break;
      }
      let est = 64_usize.saturating_add(p.payload().len());
      if !entry_li.is_empty()
        && (entry_li.len() >= MAX_CATCHUP_REPLY_ENTRIES
          || total_bytes.saturating_add(est) > MAX_CATCHUP_REPLY_BYTES)
      {
        break;
      }
      total_bytes = total_bytes.saturating_add(est);
      entry_li.push((s, p.to_proposal()));
    }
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

  pub(super) fn on_catch_up_reply(
    &mut self,
    from: NodeId,
    entry_li: Vec<(Slot, Proposal)>,
    snap_slot: Option<Slot>,
    out: &mut Vec<Action>,
  ) {
    if let Some(through) = snap_slot {
      if !self.committed_cfg.is_voter(from) && !self.config_at(through).is_voter(from) {
        return;
      }
      if through.0 >= self.next_commit_slot {
        out.push(Action::NeedSnapshot {
          peer: from,
          through,
        });
      }
      return;
    }
    if entry_li.len() > MAX_CATCHUP_REPLY_ENTRIES {
      return;
    }
    let before_commit = self.next_commit_slot;
    let mut buf = StepBuf::new(self.next_commit_slot);
    for (slot, prop) in entry_li {
      if (!self.config_at(slot).is_voter(from) && !self.committed_cfg.is_voter(from))
        || prop.payload.len() > self.max_payload_byte
      {
        continue;
      }
      let shared = self.intern_proposal(prop);
      if self.record_decision(slot, &shared, &mut buf).is_err() {
        out.extend(
          buf
            .pre_act
            .into_iter()
            .filter(|a| matches!(a, Action::Dropped { .. })),
        );
        out.extend(self.fence());
        return;
      }
    }
    self.drain_commit(&mut buf);
    let peer_ahead = self
      .peer_committed
      .get(&from)
      .is_some_and(|&ps| ps.0 >= self.next_commit_slot)
      || (self.pending_install_through.is_none()
        && self.read_round_peer_ahead(from, self.next_commit_slot));
    if self.next_commit_slot > before_commit && peer_ahead {
      buf.gated_env.push(Envelope {
        from: self.self_id,
        to: from,
        msg: Msg::CatchUpReq {
          from_slot: Slot(self.next_commit_slot),
        },
      });
    }
    self.flush_step_buf(buf, out);
  }

  pub(super) fn heartbeat_committed_slot(&self) -> Option<Slot> {
    let durable = self.committed_slot()?;
    let min_unpersisted = self.unpersisted_slots.keys().min().copied();
    match min_unpersisted {
      Some(u) if u <= durable => u.0.checked_sub(1).map(Slot),
      _ => Some(durable),
    }
  }

  pub(super) fn on_tick_inner(&mut self, persist_budget: Option<usize>, out: &mut Vec<Action>) {
    self.tick_now = self.tick_now.saturating_add(1);
    if self.tick_now.is_multiple_of(self.retransmit_tick) {
      let mut env_li = Vec::new();
      for (&slot, proposer) in &self.proposer_map {
        if self.unpersisted_slots.contains_key(&slot)
          || !self.config_at(slot).is_voter(self.self_id)
        {
          continue;
        }
        self.emit_proposer_req(slot, proposer, &mut env_li);
      }
      for env in env_li {
        out.push(Action::Send(env));
      }
      for act in self.retransmit_read_barriers() {
        if let Some(env) = self.read_action_envelope(act) {
          out.push(Action::Send(env));
        }
      }
      self.emit_read_round_catchup(out);
    }
    let gap_persists = self.drive_stalled_gaps(persist_budget, out);
    if self.fenced {
      return;
    }
    if self.tick_now.is_multiple_of(self.heartbeat_tick) {
      let committed = self.heartbeat_committed_slot();
      if committed.is_some()
        || !self.committed_cfg.is_voter(self.self_id)
        || !self.learner_set.is_empty()
      {
        let peers = self.comm_peer_li();
        out.reserve(peers.len());
        for peer in peers {
          out.push(Action::Send(Envelope {
            from: self.self_id,
            to: peer,
            msg: Msg::Heartbeat {
              sender: self.self_id,
              committed_slot: committed,
            },
          }));
        }
      }
    }
    if persist_budget.is_none_or(|b| gap_persists < b) {
      self.try_drive_reconfig(out);
    }
  }
}
