//! Crash recovery and checkpoint export for [`Replica`].

use std::cmp::Ordering;

use super::types::RegisterEntry;
use crate::{
  config::{ConfigCmd, VoterConfig},
  durable::{PersistRecord, Snapshot, SnapshotMeta},
  error::{ConsensusErr, ConsensusResult},
  proposal::{MAX_SLOT, MAX_STEP, Slot},
  replica::{ConsensusCfg, Replica},
};

/// Snapshot payload included in a full checkpoint export.
pub(super) enum CheckpointSnap {
  Full(Snapshot),
  Meta(SnapshotMeta),
}

impl CheckpointSnap {
  fn through_slot(&self) -> Slot {
    match self {
      Self::Full(snap) => snap.through_slot,
      Self::Meta(meta) => meta.through_slot,
    }
  }
}

impl Replica {
  /// Reconstructs a voting replica from `records` with explicit genesis `cfg` and `tick_now` clock.
  pub fn recover(
    cfg: ConsensusCfg,
    records: &[PersistRecord],
    tick_now: u64,
  ) -> ConsensusResult<Self> {
    let mut rep = Self::new(cfg)?;
    rep.replay_records(records, tick_now)?;
    Ok(rep)
  }

  /// Reconstructs a learner/candidate replica from `records` with explicit cluster `cfg` and `tick_now` clock.
  pub fn recover_learner(
    cfg: ConsensusCfg,
    records: &[PersistRecord],
    tick_now: u64,
  ) -> ConsensusResult<Self> {
    let mut rep = Self::new_learner(cfg)?;
    rep.replay_records(records, tick_now)?;
    Ok(rep)
  }

  fn replay_records(&mut self, records: &[PersistRecord], tick_now: u64) -> ConsensusResult<()> {
    self.tick_now = tick_now;
    let mut max_seen_inc = 0_u64;
    let mut meta_snap_through: Option<Option<Slot>> = None;
    let mut meta_voter_cfg: Option<VoterConfig> = None;
    let mut snap_cfg_seen: Option<(Slot, Option<VoterConfig>, Option<VoterConfig>)> = None;

    for rec in records {
      match rec {
        PersistRecord::Incarnation(inc) => {
          max_seen_inc = max_seen_inc.max(*inc);
        }
        PersistRecord::Meta {
          member_li,
          tick_now: rec_tick,
          next_seq,
          next_commit_slot,
          snap_through,
          voter_cfg,
        } => {
          let mut sorted = member_li.clone();
          sorted.sort_unstable();
          let matches_initial = sorted == self.initial_voter_li;
          let matches_committed = voter_cfg
            .as_ref()
            .is_some_and(|vc| vc.voter_li() == self.initial_voter_li);
          if !matches_initial && !matches_committed {
            return Err(ConsensusErr::MemberMismatch);
          }
          if let Some(vc) = voter_cfg {
            vc.validate()?;
            meta_voter_cfg = Some(vc.clone());
          }
          self.tick_now = self.tick_now.max(*rec_tick);
          self.next_seq = self.next_seq.max(*next_seq);
          self.next_commit_slot = self.next_commit_slot.max(*next_commit_slot);
          meta_snap_through = Some(*snap_through);
          if let Some(slot) = *snap_through
            && self.snap_through.is_none_or(|prev| slot > prev)
          {
            self.snap_through = Some(slot);
            self.note_known_slot(slot);
            self.prune_through(slot, false, &mut Vec::new());
          }
        }
        PersistRecord::Snapshot(snap) => {
          if !snap.verify() {
            return Err(ConsensusErr::CorruptSnapshot);
          }
          self.replay_snap_meta(&snap.meta(), &mut max_seen_inc, &mut snap_cfg_seen);
        }
        PersistRecord::SnapshotMeta(meta) => {
          if !meta.verify_meta() {
            return Err(ConsensusErr::CorruptSnapshot);
          }
          self.replay_snap_meta(meta, &mut max_seen_inc, &mut snap_cfg_seen);
        }
        PersistRecord::Register {
          slot,
          cfg_epoch,
          register,
        } => {
          if slot.0 > MAX_SLOT || register.step > MAX_STEP {
            return Err(ConsensusErr::InvalidConfig);
          }
          for p in [&register.first, &register.agg, &register.prev_agg]
            .into_iter()
            .flatten()
          {
            if p.key.origin == self.self_id {
              max_seen_inc = max_seen_inc.max(p.key.incarnation);
            }
          }
          if self.snap_through.is_none_or(|s| *slot > s) {
            self.register_map.insert(
              *slot,
              RegisterEntry {
                cfg_epoch: *cfg_epoch,
                register: register.clone(),
              },
            );
            self.note_known_slot(*slot);
          }
        }
        PersistRecord::Decided { slot, proposal } => {
          if slot.0 > MAX_SLOT {
            return Err(ConsensusErr::InvalidConfig);
          }
          if proposal.key.origin == self.self_id {
            max_seen_inc = max_seen_inc.max(proposal.key.incarnation);
            self.next_seq = self.next_seq.max(proposal.key.seq.saturating_add(1));
          }
          if self.snap_through.is_none_or(|s| *slot > s) {
            let shared = self.intern_proposal_ref(proposal)?;
            if let Some(existing) = self.decided_map.get(slot) {
              if existing.key != proposal.key {
                return Err(ConsensusErr::InvalidConfig);
              }
            } else {
              self.register_map.remove(slot);
              self.decided_map.insert(*slot, shared);
              self.note_known_slot(*slot);
            }
          }
        }
        PersistRecord::CommitFrontier { next_commit_slot } => {
          self.next_commit_slot = self.next_commit_slot.max(*next_commit_slot);
        }
        PersistRecord::Seq { next_seq } => {
          self.next_seq = self.next_seq.max(*next_seq);
        }
      }
    }

    let snap_through_seen = snap_cfg_seen.as_ref().map(|(s, ..)| *s);
    match (meta_snap_through, snap_through_seen) {
      (Some(meta_st), snap_st) if meta_st != snap_st => {
        return Err(ConsensusErr::SnapshotMetaMismatch {
          meta_through: meta_st,
          snap_through: snap_st,
        });
      }
      (None, Some(s)) => {
        return Err(ConsensusErr::SnapshotMetaMismatch {
          meta_through: None,
          snap_through: Some(s),
        });
      }
      _ => {}
    }

    self.durable_next_commit_slot = self.next_commit_slot;
    if let Some(last_committed) = self.next_commit_slot.checked_sub(1) {
      self.note_known_slot(Slot(last_committed));
    }

    // Install snapshot baseline configuration first so intermediate ConfigCmd entries
    // above snap_through reconstruct the full cfg_history in strictly ascending order.
    if let Some((through, snap_cfg, pending_cfg)) = snap_cfg_seen {
      Self::validate_snapshot_cfgs(snap_cfg.as_ref(), pending_cfg.as_ref(), through, None)?;
      let next_slot = Slot(through.0.saturating_add(1));
      if let Some(svc) = &snap_cfg {
        if let Some(mvc) = &meta_voter_cfg
          && mvc.effective_slot <= next_slot
          && mvc.cfg_epoch > svc.cfg_epoch
        {
          return Err(ConsensusErr::CorruptSnapshot);
        }
        self.schedule_committed_cfg(svc.clone());
      } else if let Some(mvc) = &meta_voter_cfg {
        if mvc.effective_slot <= next_slot {
          self.schedule_committed_cfg(mvc.clone());
        } else if mvc.cfg_epoch > 0 {
          return Err(ConsensusErr::CorruptSnapshot);
        }
      }
      if let Some(pc) = pending_cfg {
        self.schedule_committed_cfg(pc);
      }
    }

    let committed_cfg_entries: Vec<(Slot, ConfigCmd)> = self
      .decided_map
      .range(..Slot(self.durable_next_commit_slot))
      .filter_map(|(&slot, proposal)| {
        let cmd = ConfigCmd::decode(proposal.payload())?;
        (cmd.cfg_epoch() > self.latest_cfg().cfg_epoch).then_some((slot, cmd))
      })
      .collect();
    for (slot, cmd) in committed_cfg_entries {
      if !self.validate_incoming_config_cmd(slot, &cmd) {
        return Err(ConsensusErr::MemberMismatch);
      }
      self.apply_committed_config_cmd(slot, cmd)?;
    }

    self.activate_effective_cfgs();

    if let Some(mvc) = &meta_voter_cfg {
      match mvc.cfg_epoch.cmp(&self.committed_cfg.cfg_epoch) {
        Ordering::Greater => {
          if mvc.effective_slot > Slot(self.durable_next_commit_slot) {
            return Err(ConsensusErr::MemberMismatch);
          }
          self.install_active_cfg(mvc.clone());
        }
        Ordering::Equal => {
          if self.committed_cfg != *mvc {
            return Err(ConsensusErr::MemberMismatch);
          }
        }
        Ordering::Less => {
          if mvc.effective_slot > Slot(self.durable_next_commit_slot)
            || self
              .cfg_history
              .iter()
              .find(|cfg| cfg.cfg_epoch == mvc.cfg_epoch)
              .is_none_or(|hist| hist != mvc)
          {
            return Err(ConsensusErr::MemberMismatch);
          }
        }
      }
    }

    // Drop any register shadowed by a decided slot or mismatched with the governing config_at(slot).
    self
      .register_map
      .retain(|s, _| !self.decided_map.contains_key(s));
    let stale_slots: Vec<Slot> = self
      .register_map
      .iter()
      .filter_map(|(&slot, entry)| {
        (entry.cfg_epoch != self.config_at(slot).cfg_epoch).then_some(slot)
      })
      .collect();
    for s in stale_slots {
      self.register_map.remove(&s);
    }

    self.incarnation = max_seen_inc
      .checked_add(1)
      .ok_or(ConsensusErr::InvalidConfig)?;
    self.incarnation_persisted = false;
    self.rng.mix_seed(self.next_seq, self.tick_now);
    self.tuner.reset(1, self.tick_now);
    Ok(())
  }

  fn replay_snap_meta(
    &mut self,
    meta: &SnapshotMeta,
    max_seen_inc: &mut u64,
    snap_cfg_seen: &mut Option<(Slot, Option<VoterConfig>, Option<VoterConfig>)>,
  ) {
    self.merge_snap_watermarks(&meta.origin_watermarks);
    for &(origin, inc, _) in &meta.origin_watermarks {
      if origin == self.self_id {
        *max_seen_inc = (*max_seen_inc).max(inc);
      }
    }
    let through = meta.through_slot;
    if snap_cfg_seen
      .as_ref()
      .is_none_or(|(prev, ..)| through >= *prev)
    {
      *snap_cfg_seen = Some((through, meta.voter_cfg.clone(), meta.pending_cfg.clone()));
    }
    if self.snap_through.is_none_or(|prev| through > prev) {
      self.snap_through = Some(through);
    }
    self.next_commit_slot = self.next_commit_slot.max(through.0.saturating_add(1));
    self.note_known_slot(through);
    self.prune_through(through, false, &mut Vec::new());
  }

  /// Exports a full self-contained checkpoint suitable for atomic replace persistence.
  #[must_use]
  pub fn export_checkpoint(&self, snap: Option<Snapshot>) -> Vec<PersistRecord> {
    self.export_checkpoint_with_cfg(
      snap.map(CheckpointSnap::Full),
      self.durable_next_commit_slot,
      self.committed_cfg.clone(),
      self.incarnation,
    )
  }

  pub(super) fn export_checkpoint_with_cfg(
    &self,
    snap: Option<CheckpointSnap>,
    next_commit_slot: u64,
    voter_cfg: VoterConfig,
    incarnation: u64,
  ) -> Vec<PersistRecord> {
    let snap_through = snap.as_ref().map(CheckpointSnap::through_slot);
    let mut records = Vec::with_capacity(3 + self.register_map.len() + self.decided_map.len());
    records.push(PersistRecord::Meta {
      member_li: self.initial_voter_li.clone(),
      tick_now: self.tick_now,
      next_seq: self.next_seq,
      next_commit_slot,
      snap_through,
      voter_cfg: Some(voter_cfg),
    });
    records.push(PersistRecord::Incarnation(incarnation));
    if let Some(item) = snap {
      match item {
        CheckpointSnap::Full(s) => records.push(PersistRecord::Snapshot(s)),
        CheckpointSnap::Meta(m) => records.push(PersistRecord::SnapshotMeta(m)),
      }
    }
    let mut reg_slots: Vec<Slot> = self
      .register_map
      .keys()
      .copied()
      .filter(|&slot| snap_through.is_none_or(|s| slot > s))
      .collect();
    reg_slots.sort_unstable();
    for slot in reg_slots {
      if let Some(entry) = self.register_map.get(&slot) {
        records.push(PersistRecord::Register {
          slot,
          cfg_epoch: entry.cfg_epoch,
          register: entry.register.clone(),
        });
      }
    }
    for (&slot, proposal) in &self.decided_map {
      if snap_through.is_some_and(|s| slot <= s) {
        continue;
      }
      records.push(PersistRecord::Decided {
        slot,
        proposal: proposal.to_proposal(),
      });
    }
    records
  }
}
