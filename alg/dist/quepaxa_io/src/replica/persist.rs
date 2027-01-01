//! Persistence completion and snapshot installation handlers for [`Replica`].

use super::{
  Replica, merge_origin_watermark,
  recover::CheckpointSnap,
  types::{Action, CFG_LAG, DropReason, PersistEffect, StepBuf},
};
use crate::{
  config::{ConfigCmd, VoterConfig, VoterPhase},
  durable::{PersistId, PersistMode, Snapshot, SnapshotMeta},
  error::{ConsensusErr, ConsensusResult},
  proposal::Slot,
};

impl Replica {
  fn release_unpersisted_slots(&mut self, slots: &[Slot]) -> Vec<Slot> {
    let mut cleared_slots = Vec::new();
    for slot in slots {
      if let Some(count) = self.unpersisted_slots.get_mut(slot) {
        if *count <= 1 {
          self.unpersisted_slots.remove(slot);
          cleared_slots.push(*slot);
        } else {
          *count -= 1;
        }
      }
    }
    cleared_slots
  }

  /// Aborts an unexecuted stale `Replace` job without fencing, releasing its
  /// pending persistence bookkeeping and resuming commit/read progress.
  pub fn abort_stale_replace(&mut self, id: PersistId) -> Vec<Action> {
    if self.fenced {
      return Vec::new();
    }
    let Some(pending) = self.pending_persist.remove(&id) else {
      return Vec::new();
    };
    let _ = self.release_unpersisted_slots(&pending.slots);
    let mut cleared_install = false;
    for effect in pending.effects {
      match effect {
        PersistEffect::InstallSnapshot(snap) => {
          if self.pending_install_through == Some(snap.through_slot) {
            self.pending_install_through = None;
            cleared_install = true;
          }
        }
        PersistEffect::InstallSnapshotMeta(meta) => {
          if self.pending_install_through == Some(meta.through_slot) {
            self.pending_install_through = None;
            cleared_install = true;
          }
        }
        PersistEffect::Compact { through } => {
          if self.pending_compact_through == Some(through) {
            self.pending_compact_through = None;
          }
        }
        PersistEffect::Incarnation(_) | PersistEffect::Commits { .. } => {}
      }
    }
    let mut out = Vec::new();
    if cleared_install {
      let mut buf = StepBuf::new(self.next_commit_slot);
      self.drain_commit(&mut buf);
      self.flush_step_buf(buf, &mut out);
      if !self.fenced && self.pending_read_barrier_count() > 0 {
        let mut read_acts = Vec::new();
        self.pump_read_rounds(&mut read_acts);
        if !read_acts.is_empty() {
          self.emit_internal_read_actions(read_acts, &mut out);
        }
      }
    }
    out
  }

  pub(super) fn on_persisted_inner(
    &mut self,
    id: PersistId,
    mut can_emit_persist: impl FnMut(usize) -> bool,
    out: &mut Vec<Action>,
  ) {
    let Some(pending) = self.pending_persist.remove(&id) else {
      return;
    };
    let cleared_slots = self.release_unpersisted_slots(&pending.slots);
    let mut check_drain = false;
    let mut check_reconfig = false;
    for effect in pending.effects {
      match effect {
        PersistEffect::Incarnation(inc) => {
          if inc == self.incarnation {
            self.incarnation_persisted = true;
          }
        }
        PersistEffect::Commits {
          entries,
          new_next_commit,
        } => {
          for (slot, key, payload) in entries {
            self.live_proposals.remove(&key);
            if let Some(cmd) = ConfigCmd::decode(&payload) {
              if self.snap_through.is_none_or(|s| slot > s)
                && cmd.cfg_epoch() > self.latest_cfg().cfg_epoch
                && !self.validate_incoming_config_cmd(slot, &cmd)
              {
                out.extend(self.fence());
                return;
              }
              match self.apply_committed_config_cmd(slot, cmd) {
                Ok(Some(next_cfg)) => {
                  self.durable_next_commit_slot =
                    self.durable_next_commit_slot.max(slot.0.saturating_add(1));
                  if self.snap_through.is_none_or(|s| slot > s) {
                    out.push(Action::ConfigChanged {
                      decided_slot: Some(slot),
                      cfg: next_cfg,
                    });
                  }
                  if let Some(active) = self.activate_effective_cfgs() {
                    self.on_committed_config_applied(active.effective_slot, out);
                  }
                  check_reconfig = true;
                }
                Ok(None) => {
                  self.durable_next_commit_slot =
                    self.durable_next_commit_slot.max(slot.0.saturating_add(1));
                }
                Err(_) => {
                  out.extend(self.fence());
                  return;
                }
              }
            } else if ConfigCmd::is_noop_payload(&payload) {
              self.durable_next_commit_slot =
                self.durable_next_commit_slot.max(slot.0.saturating_add(1));
              if self.snap_through.is_none_or(|s| slot > s) {
                out.push(Action::Skip { slot });
              }
            } else {
              self.durable_next_commit_slot =
                self.durable_next_commit_slot.max(slot.0.saturating_add(1));
              if self.snap_through.is_none_or(|s| slot > s) {
                out.push(Action::Commit {
                  slot,
                  key,
                  payload: payload.to_vec(),
                });
              }
            }
          }
          self.durable_next_commit_slot = self.durable_next_commit_slot.max(new_next_commit);
          if let Some(active) = self.activate_effective_cfgs() {
            self.on_committed_config_applied(active.effective_slot, out);
            check_reconfig = true;
          }
          if self.reconfig_state.is_some() || self.has_pending_effective_config() {
            check_reconfig = true;
          }
        }
        PersistEffect::Compact { through } => {
          if self.snap_through.is_none_or(|prev| through > prev) {
            let keys: Vec<_> = self
              .decided_map
              .range(..=through)
              .map(|(_, prop)| prop.key)
              .collect();
            for key in keys {
              merge_origin_watermark(&mut self.snap_watermarks, key);
            }
            self.snap_through = Some(through);
            self.prune_through(through, false, out);
          }
          if self.pending_compact_through == Some(through) {
            self.pending_compact_through = None;
          }
        }
        PersistEffect::InstallSnapshot(snap) => {
          if !self.apply_installed_snap_meta(&snap.meta(), out) {
            return;
          }
          out.push(Action::SnapshotInstalled(snap));
          check_drain = true;
          check_reconfig = true;
        }
        PersistEffect::InstallSnapshotMeta(meta) => {
          if !self.apply_installed_snap_meta(&meta, out) {
            return;
          }
          out.push(Action::SnapshotMetaInstalled(meta));
          check_drain = true;
          check_reconfig = true;
        }
      }
    }
    if check_drain {
      let mut buf = StepBuf::new(self.next_commit_slot);
      self.drain_commit(&mut buf);
      self.flush_step_buf(buf, out);
    }
    let mut emitted_persists = out
      .iter()
      .filter(|act| matches!(act, Action::Persist { .. }))
      .count();
    let mut permit_exhausted = false;
    for slot in cleared_slots {
      if self.fenced || permit_exhausted {
        break;
      }
      if self.pending_gap_slots.contains(&slot) {
        if !can_emit_persist(emitted_persists) {
          permit_exhausted = true;
          break;
        }
        self.pending_gap_slots.remove(&slot);
        let before = out.len();
        self.drive_gap_slot(slot, out);
        emitted_persists = emitted_persists.saturating_add(
          out[before..]
            .iter()
            .filter(|act| matches!(act, Action::Persist { .. }))
            .count(),
        );
      }
    }
    if check_reconfig && !self.fenced && !permit_exhausted && can_emit_persist(emitted_persists) {
      self.try_drive_reconfig(out);
    }
    if !self.fenced && self.pending_read_barrier_count() > 0 {
      let mut read_acts = Vec::new();
      self.pump_read_rounds(&mut read_acts);
      if !read_acts.is_empty() {
        self.emit_internal_read_actions(read_acts, out);
      }
    }
  }

  fn prune_stale_incarnation_proposers(&mut self, out: &mut Vec<Action>) {
    let mut stale_slots: Vec<Slot> = self
      .proposer_map
      .iter()
      .filter_map(|(&s, p)| {
        let own_key = p.own_key();
        let stale_self = own_key.origin == self.self_id && own_key.incarnation < self.incarnation;
        (stale_self || self.is_stale_incarnation_key(own_key)).then_some(s)
      })
      .collect();
    stale_slots.sort_unstable();
    for s in stale_slots {
      if let Some(p) = self.proposer_map.remove(&s) {
        let own_key = p.own_key();
        if self.live_proposals.remove(&own_key).is_some() {
          out.push(Action::Dropped {
            key: own_key,
            slot: Some(s),
            reason: DropReason::SnapshotCovered,
          });
        }
        self.on_config_slot_lost(s, false);
      }
    }
  }

  fn on_committed_config_applied(&mut self, effective_slot: Slot, out: &mut Vec<Action>) {
    let is_voter = self.committed_cfg.is_voter(self.self_id);
    let mut drop_slots: Vec<Slot> = self
      .proposer_map
      .iter()
      .filter_map(|(&s, p)| {
        if s >= effective_slot && (!is_voter || p.cfg_epoch() < self.config_at(s).cfg_epoch) {
          Some(s)
        } else {
          None
        }
      })
      .collect();
    drop_slots.sort_unstable();
    for s in drop_slots {
      if let Some(p) = self.proposer_map.remove(&s) {
        let own_key = p.own_key();
        if self.live_proposals.remove(&own_key).is_some() {
          let reason = if is_voter {
            super::types::DropReason::Preempted
          } else {
            super::types::DropReason::Fenced
          };
          out.push(Action::Dropped {
            key: own_key,
            slot: Some(s),
            reason,
          });
        }
      }
    }
    let min_epoch = self.committed_cfg.cfg_epoch;
    self
      .register_map
      .retain(|&s, entry| s < effective_slot || (is_voter && entry.cfg_epoch >= min_epoch));
    self
      .pending_gap_slots
      .retain(|&s| s < effective_slot || self.register_map.contains_key(&s));
  }

  pub(super) fn validate_snapshot_cfgs(
    voter_cfg: Option<&VoterConfig>,
    pending_cfg: Option<&VoterConfig>,
    through: Slot,
    min_voter_epoch: Option<u64>,
  ) -> ConsensusResult<()> {
    let Some(next_slot) = through.0.checked_add(1).map(Slot) else {
      return Err(ConsensusErr::CorruptSnapshot);
    };
    if let Some(vc) = voter_cfg {
      vc.validate().map_err(|_| ConsensusErr::CorruptSnapshot)?;
      if vc.effective_slot > next_slot || min_voter_epoch.is_some_and(|min| vc.cfg_epoch < min) {
        return Err(ConsensusErr::CorruptSnapshot);
      }
    }
    if let Some(pc) = pending_cfg {
      let Some(vc) = voter_cfg else {
        return Err(ConsensusErr::CorruptSnapshot);
      };
      pc.validate().map_err(|_| ConsensusErr::CorruptSnapshot)?;
      let Some(expected_ep) = vc.cfg_epoch.checked_add(1) else {
        return Err(ConsensusErr::CorruptSnapshot);
      };
      let max_eff = Slot(through.0.saturating_add(CFG_LAG));
      if pc.cfg_epoch != expected_ep
        || pc.effective_slot <= next_slot
        || pc.effective_slot > max_eff
      {
        return Err(ConsensusErr::CorruptSnapshot);
      }
      let valid_transition = match (&vc.phase, &pc.phase) {
        (VoterPhase::Single { voter_li: old_v }, VoterPhase::Joint { old_li, new_li }) => {
          old_li == old_v && new_li != old_v
        }
        (
          VoterPhase::Joint {
            new_li: joint_new, ..
          },
          VoterPhase::Single { voter_li },
        ) => voter_li == joint_new,
        _ => false,
      };
      if !valid_transition {
        return Err(ConsensusErr::CorruptSnapshot);
      }
    }
    Ok(())
  }

  // Replace discards all decisions through the snapshot. The replacement must
  // carry each known configuration until a later epoch has actually taken over.
  fn validate_snapshot_progress(&self, meta: &SnapshotMeta) -> ConsensusResult<()> {
    let next = Slot(meta.through_slot.0.saturating_add(1));
    let active = meta.voter_cfg.as_ref().unwrap_or(&self.committed_cfg);
    let check = |known: &VoterConfig| {
      let preserved = if known.effective_slot > next {
        meta.pending_cfg.as_ref() == Some(known)
      } else {
        active == known
          || (active.cfg_epoch > known.cfg_epoch && active.effective_slot > known.effective_slot)
      };
      if preserved {
        Ok(())
      } else {
        Err(ConsensusErr::CorruptSnapshot)
      }
    };
    check(&self.committed_cfg)?;
    let mut epoch = self.latest_cfg().cfg_epoch;
    if epoch > self.committed_cfg.cfg_epoch {
      check(self.latest_cfg())?;
    }

    // An earlier Replace can be queued before its acknowledgement updates cfg_history.
    if self.pending_install_through.is_some() {
      for pending in self.pending_persist.values() {
        for effect in &pending.effects {
          let (voter_cfg, pending_cfg) = match effect {
            PersistEffect::InstallSnapshot(prev) => (&prev.voter_cfg, &prev.pending_cfg),
            PersistEffect::InstallSnapshotMeta(prev) => (&prev.voter_cfg, &prev.pending_cfg),
            _ => continue,
          };
          for cfg in voter_cfg.iter().chain(pending_cfg) {
            check(cfg)?;
            epoch = epoch.max(cfg.cfg_epoch);
          }
        }
      }
    }

    // Include decisions queued for commit but not yet reflected in cfg_history.
    for (&slot, proposal) in self
      .decided_map
      .range(Slot(self.durable_next_commit_slot)..Slot(self.next_commit_slot))
    {
      if let Some(cmd) = ConfigCmd::decode(proposal.payload())
        && cmd.cfg_epoch() > epoch
      {
        epoch = cmd.cfg_epoch();
        check(&cmd.into_voter_config(Slot(slot.0.saturating_add(CFG_LAG))))?;
      }
    }
    Ok(())
  }

  fn apply_installed_snap_meta(&mut self, meta: &SnapshotMeta, out: &mut Vec<Action>) -> bool {
    self.merge_snap_watermarks(&meta.origin_watermarks);
    let snap_self_inc = meta
      .origin_watermarks
      .iter()
      .find(|(origin, ..)| *origin == self.self_id)
      .map_or(0, |(_, inc, _)| *inc);
    if snap_self_inc >= self.incarnation {
      let Some(next_inc) = snap_self_inc.checked_add(1) else {
        out.extend(self.fence());
        return false;
      };
      self.incarnation = next_inc;
      self.next_seq = 1;
      self.incarnation_persisted = false;
      self.reset_stale_read_round();
    }
    let mut installed_voter_cfg = None;
    let mut installed_pending_cfg = None;
    if let Some(vc) = &meta.voter_cfg {
      if vc.validate().is_err() {
        out.extend(self.fence());
        return false;
      }
      if vc.cfg_epoch > self.latest_cfg().cfg_epoch {
        self.schedule_committed_cfg(vc.clone());
        installed_voter_cfg = Some(vc.clone());
      }
    }
    if let Some(pc) = &meta.pending_cfg {
      if pc.validate().is_err() {
        out.extend(self.fence());
        return false;
      }
      if pc.cfg_epoch > self.latest_cfg().cfg_epoch {
        self.schedule_committed_cfg(pc.clone());
        installed_pending_cfg = Some(pc.clone());
      }
    }
    let through = meta.through_slot;
    if self.snap_through.is_none_or(|prev| through > prev) {
      self.snap_through = Some(through);
    }
    if self.pending_install_through == Some(through) {
      self.pending_install_through = None;
    }
    if self.pending_compact_through.is_some_and(|s| s <= through) {
      self.pending_compact_through = None;
    }
    let snap_next = through.0.saturating_add(1);
    self.next_commit_slot = self.next_commit_slot.max(snap_next);
    self.durable_next_commit_slot = self.durable_next_commit_slot.max(snap_next);
    self.note_known_slot(through);
    self.prune_through(through, true, out);
    self.prune_stale_incarnation_proposers(out);
    if let Some(active) = self.activate_effective_cfgs() {
      self.on_committed_config_applied(active.effective_slot, out);
    }
    if let Some(vc) = installed_voter_cfg {
      out.push(Action::ConfigChanged {
        decided_slot: None,
        cfg: vc,
      });
    }
    if let Some(pc) = installed_pending_cfg {
      out.push(Action::ConfigChanged {
        decided_slot: None,
        cfg: pc,
      });
    }
    true
  }

  fn prepare_install_snapshot_meta(
    &mut self,
    meta: &SnapshotMeta,
  ) -> ConsensusResult<(u64, VoterConfig, u64)> {
    if !meta.verify_meta() {
      return Err(ConsensusErr::CorruptSnapshot);
    }
    if meta.voter_cfg.is_none()
      && (self.latest_cfg().cfg_epoch > 0 || self.has_uncommitted_config())
    {
      return Err(ConsensusErr::CorruptSnapshot);
    }
    Self::validate_snapshot_cfgs(
      meta.voter_cfg.as_ref(),
      meta.pending_cfg.as_ref(),
      meta.through_slot,
      Some(self.committed_cfg.cfg_epoch),
    )?;
    let min_local = self
      .next_commit_slot
      .max(
        self
          .pending_install_through
          .map_or(0, |s| s.0.saturating_add(1)),
      )
      .max(
        self
          .pending_compact_through
          .map_or(0, |s| s.0.saturating_add(1)),
      );
    if meta.through_slot.0 < min_local {
      return Err(ConsensusErr::StaleSnapshot {
        snap_slot: meta.through_slot,
        local_slot: Slot(min_local),
      });
    }
    self.validate_snapshot_progress(meta)?;
    let target_through = meta.through_slot;
    let target_next = self
      .next_commit_slot
      .max(target_through.0.saturating_add(1));
    let target_cfg = match &meta.voter_cfg {
      Some(vc) => vc.clone(),
      None => self.committed_cfg.clone(),
    };
    let snap_self_inc = meta
      .origin_watermarks
      .iter()
      .find(|(origin, ..)| *origin == self.self_id)
      .map_or(0, |(_, inc, _)| *inc);
    let next_snap_inc = snap_self_inc
      .checked_add(1)
      .ok_or(ConsensusErr::CorruptSnapshot)?;
    let target_inc = self.incarnation.max(next_snap_inc);
    self.pending_install_through = Some(target_through);
    Ok((target_next, target_cfg, target_inc))
  }

  pub(super) fn on_install_snapshot(
    &mut self,
    snap: Snapshot,
    out: &mut Vec<Action>,
  ) -> ConsensusResult<()> {
    if !snap.verify() {
      return Err(ConsensusErr::CorruptSnapshot);
    }
    let meta = snap.meta();
    let (target_next, target_cfg, target_inc) = self.prepare_install_snapshot_meta(&meta)?;
    let records = self.export_checkpoint_with_cfg(
      Some(CheckpointSnap::Full(snap.clone())),
      target_next,
      target_cfg,
      target_inc,
    );
    self.emit_persist(
      PersistMode::Replace,
      records,
      Vec::new(),
      vec![PersistEffect::InstallSnapshot(snap)],
      out,
    );
    Ok(())
  }

  pub(super) fn on_install_snapshot_meta(
    &mut self,
    meta: SnapshotMeta,
    out: &mut Vec<Action>,
  ) -> ConsensusResult<()> {
    let (target_next, target_cfg, target_inc) = self.prepare_install_snapshot_meta(&meta)?;
    let records = self.export_checkpoint_with_cfg(
      Some(CheckpointSnap::Meta(meta.clone())),
      target_next,
      target_cfg,
      target_inc,
    );
    self.emit_persist(
      PersistMode::Replace,
      records,
      Vec::new(),
      vec![PersistEffect::InstallSnapshotMeta(meta)],
      out,
    );
    Ok(())
  }
}
