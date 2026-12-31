//! Gap-slot recovery and stalled pipeline healing.

use super::{
  Replica,
  types::{Action, MAX_PIPELINE_GAP, StepBuf},
};
use crate::{
  config::ConfigCmd,
  durable::PersistRecord,
  proposal::{Proposal, Slot, ValueKey},
  proposer::ProposerRole,
};

impl Replica {
  pub(super) fn max_active_slot(&self) -> Option<Slot> {
    let dec = self.decided_map.last_key_value().map(|(&s, _)| s);
    let reg = self.register_map.keys().copied().max();
    let prop = self.proposer_map.keys().copied().max();
    [dec, reg, prop].into_iter().flatten().max()
  }

  pub(super) fn drive_gap_slot(&mut self, slot: Slot, out: &mut Vec<Action>) {
    if self.fenced
      || self.pending_install_through.is_some()
      || !self.config_at(slot).is_voter(self.self_id)
      || slot.0 < self.next_commit_slot
      || self.snap_through.is_some_and(|s| slot <= s)
      || self.decided_map.contains_key(&slot)
      || self.proposer_map.contains_key(&slot)
    {
      return;
    }
    if self.unpersisted_slots.contains_key(&slot) {
      self.pending_gap_slots.insert(slot);
      return;
    }
    self.pending_gap_slots.remove(&slot);
    let existing_non_cfg = self.register_map.get(&slot).and_then(|e| {
      let cands = [&e.register.agg, &e.register.first, &e.register.prev_agg];
      cands
        .into_iter()
        .flatten()
        .find(|p| {
          !ConfigCmd::is_reserved_payload(&p.payload) && !self.is_stale_incarnation_key(p.key)
        })
        .or_else(|| {
          cands.into_iter().flatten().find(|p| {
            !ConfigCmd::is_config_payload(&p.payload) && !self.is_stale_incarnation_key(p.key)
          })
        })
        .cloned()
    });
    let mut buf = StepBuf::new(self.next_commit_slot);
    let mut alloc_next_seq: Option<u64> = None;
    let value = if let Some(prop) = existing_non_cfg {
      Proposal {
        priority: 0,
        key: prop.key,
        payload: prop.payload,
      }
    } else {
      let Some(next_seq) = self.next_seq.checked_add(1) else {
        out.extend(self.fence());
        return;
      };
      let seq = self.next_seq;
      alloc_next_seq = Some(next_seq);
      Proposal {
        priority: 0,
        key: ValueKey {
          origin: self.self_id,
          incarnation: self.incarnation,
          seq,
        },
        payload: ConfigCmd::encode_noop(),
      }
    };
    let proposer = match self.create_slot_proposer(slot, ProposerRole::Follower, value) {
      Ok(proposer) => proposer,
      Err(_) => {
        out.extend(self.fence());
        return;
      }
    };
    if let Some(next_seq) = alloc_next_seq {
      if !self.incarnation_persisted {
        buf
          .dur_rec
          .push(PersistRecord::Incarnation(self.incarnation));
      }
      self.next_seq = next_seq;
      buf.dur_rec.push(PersistRecord::Seq { next_seq });
    }
    self.proposer_map.insert(slot, proposer);
    self.gap_first_seen.remove(&slot);
    self.drive_proposer_local(slot, &mut buf);
    self.flush_step_buf(buf, out);
  }

  pub(super) fn drive_stalled_gaps(
    &mut self,
    max_persists: Option<usize>,
    out: &mut Vec<Action>,
  ) -> usize {
    if max_persists == Some(0) || self.fenced || self.pending_install_through.is_some() {
      return 0;
    }
    let Some(max_active) = self.max_active_slot() else {
      return 0;
    };
    if max_active.0 < self.next_commit_slot {
      return 0;
    }
    let upper_excl = max_active
      .0
      .saturating_add(1)
      .min(self.next_commit_slot.saturating_add(MAX_PIPELINE_GAP));
    let stall_ticks = self.retransmit_tick.saturating_mul(2);
    let mut to_drive = Vec::new();
    for raw in self.next_commit_slot..upper_excl {
      let s = Slot(raw);
      if !self.config_at(s).is_voter(self.self_id) {
        continue;
      }
      if self.decided_map.contains_key(&s)
        || self.proposer_map.contains_key(&s)
        || self.unpersisted_slots.contains_key(&s)
      {
        self.gap_first_seen.remove(&s);
      } else if self.register_map.contains_key(&s) || max_active > s {
        let first_tick = *self.gap_first_seen.entry(s).or_insert(self.tick_now);
        if self.tick_now.saturating_sub(first_tick) > stall_ticks {
          to_drive.push(s);
        }
      }
    }
    let mut emitted = 0_usize;
    for s in to_drive {
      if self.fenced || max_persists.is_some_and(|b| emitted >= b) {
        break;
      }
      let before = out.len();
      self.drive_gap_slot(s, out);
      emitted = emitted.saturating_add(
        out[before..]
          .iter()
          .filter(|act| matches!(act, Action::Persist { .. }))
          .count(),
      );
    }
    emitted
  }
}
