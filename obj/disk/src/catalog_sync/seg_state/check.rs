//! Integration-test verification handle for `SegLsmState` ordered segment indexes.

use std::collections::BTreeSet;

use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjResult, StreamClass};
use anydb_spi_type::Epoch;
use ihash::HashSet;

use super::{
  FreeSegKey, RelocateAcct, SegLsmState, VictimPick, VictimQuery, VictimSegKey, victim_seg_key,
};
use crate::{
  catalog::{CatalogEntry, SegLifecycleState, SegMetaEntry},
  seg_pin::SegPinTable,
};

/// Integration-test handle exposing `SegLsmState` ordered index verification against full scans.
#[derive(Default)]
pub struct SegIndexCheck {
  state: SegLsmState,
}

impl SegIndexCheck {
  /// Creates an empty segment index state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Sets the usable segment bound.
  pub fn set_usable_segs(&mut self, usable_segs: u64) {
    self.state.set_usable_segs(usable_segs);
  }

  /// Opens `seg_id` at `seg_gen` and `start_off`.
  pub fn open(&mut self, seg_id: u32, seg_gen: u64, start_off: u64) -> ObjResult<()> {
    self.state.record_opened(seg_id, seg_gen, start_off)
  }

  /// Seals `seg_id` at `seg_gen` and `end_off`.
  pub fn seal(&mut self, seg_id: u32, seg_gen: u64, end_off: u64) -> ObjResult<()> {
    self.state.record_sealed(seg_id, seg_gen, end_off)
  }

  /// Reclaims `seg_id` with bumped generation `new_gen`.
  pub fn reclaim(&mut self, seg_id: u32, new_gen: u64) -> ObjResult<()> {
    self.state.record_reclaimed(seg_id, new_gen)
  }

  /// Records a published frame on `seg_id`.
  pub fn publish(&mut self, seg_id: u32, frame_end: u64, frame_len: u64) {
    self
      .state
      .record_publish(u64::from(seg_id).saturating_add(1), frame_end, frame_len);
  }

  /// Decrements live accounting on `seg_id` using the same path as overwrite/delete.
  pub fn dec_live(&mut self, seg_id: u32, key_len: u16, stored_len: u32) {
    let entry = CatalogEntry {
      vol_id: u64::from(seg_id).saturating_add(1),
      offset: 0,
      size_byte: u64::from(stored_len),
      stored_len,
      key_len,
      obj_gen: 1,
      etag: 0,
      checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      epoch: Epoch(0),
      lsn: 1,
      content_digest: [0_u8; 16],
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    };
    self.state.dec_prev_entry(Some(&entry));
  }

  /// Relocates a live frame from `(old_seg_id, old_seg_gen)` to `(new_seg_id, new_seg_gen)`.
  pub fn relocate(&mut self, old: (u32, u64), new: (u32, u64), frame_len: u64) -> ObjResult<()> {
    self.state.record_relocate(RelocateAcct {
      old_seg_id: old.0,
      old_seg_gen: old.1,
      new_seg_id: new.0,
      new_seg_gen: new.1,
      frame_end: frame_len,
      frame_len,
    })
  }

  /// Marks `seg_id` as `Draining`.
  pub fn mark_draining(&mut self, seg_id: u32) -> bool {
    self.state.mark_draining(seg_id)
  }

  /// Marks `seg_id` as `Evacuating`.
  pub fn mark_evacuating(&mut self, seg_id: u32) -> bool {
    self.state.mark_evacuating(seg_id)
  }

  /// Returns the O(1) count of `Free` segments strictly below `usable_segs`.
  #[must_use]
  pub fn free_count_within(&self, usable_segs: u64) -> usize {
    self.state.free_count_within(usable_segs)
  }

  /// Selects the next unpinned free or tail segment slot using the ordered `free_idx`.
  #[must_use]
  pub fn select_free_seg(
    &self,
    active_seg_id: u64,
    next_seg_id: u64,
    usable_segs: u64,
    pin_table: &SegPinTable,
  ) -> Option<(u32, u64)> {
    self
      .state
      .select_free_seg(active_seg_id, next_seg_id, usable_segs, pin_table)
  }

  /// Selects the next reclaimable victim segment using the ordered `victim_idx`.
  ///
  /// Returns `Some((seg_id, is_ready))` where `is_ready` is `false` when only pinned candidates exist.
  #[must_use]
  pub fn select_next_victim(
    &self,
    active_seg_id: u64,
    usable_segs: u64,
    pin_table: &SegPinTable,
  ) -> Option<(u32, bool)> {
    let skipped = HashSet::default();
    match self.state.select_next_victim(
      VictimQuery {
        active_seg_id,
        usable_segs,
        wait_for_pins: false,
      },
      pin_table,
      &skipped,
    ) {
      VictimPick::Ready(e) => Some((e.seg_id, true)),
      VictimPick::OnlyPinned(e) => Some((e.seg_id, false)),
      VictimPick::None => None,
    }
  }

  /// Verifies all ordered indexes, counts, and selections against brute-force `seg_table` scans.
  pub fn verify_against_full_scan(
    &self,
    active_seg_id: u64,
    next_seg_id: u64,
    usable_segs: u64,
    pinned: &[u32],
  ) -> Result<(), String> {
    let expected_free: BTreeSet<FreeSegKey> = self
      .state
      .seg_table
      .values()
      .filter(|e| e.state == SegLifecycleState::Free)
      .map(|e| (e.seg_gen, e.seg_id))
      .collect();
    if self.state.free_idx != expected_free {
      return Err(format!(
        "free_idx mismatch: got {:?}, expected {expected_free:?}",
        self.state.free_idx
      ));
    }

    let expected_victims: BTreeSet<VictimSegKey> = self
      .state
      .seg_table
      .values()
      .filter_map(victim_seg_key)
      .collect();
    if self.state.victim_idx != expected_victims {
      return Err(format!(
        "victim_idx mismatch: got {:?}, expected {expected_victims:?}",
        self.state.victim_idx
      ));
    }

    let expected_free_cnt = expected_free
      .iter()
      .filter(|&&(_, sid)| u64::from(sid) < usable_segs)
      .count();
    let got_free_cnt = self.state.free_count_within(usable_segs);
    if got_free_cnt != expected_free_cnt {
      return Err(format!(
        "free_count_within mismatch: got {got_free_cnt}, expected {expected_free_cnt}"
      ));
    }

    let pin_table = SegPinTable::new();
    let _guards: Vec<_> = pinned
      .iter()
      .map(|&sid| pin_table.pin(sid, self.state.seg_gen(sid)))
      .collect();

    let expected_pick_free = self
      .state
      .seg_table
      .values()
      .filter(|e| {
        e.state == SegLifecycleState::Free
          && u64::from(e.seg_id) != active_seg_id
          && u64::from(e.seg_id) < usable_segs
          && pin_table.pin_count(e.seg_id, e.seg_gen) == 0
      })
      .min_by_key(|e| (e.seg_gen, e.seg_id))
      .map(|e| (e.seg_id, e.seg_gen))
      .or_else(|| {
        (next_seg_id < usable_segs && next_seg_id != active_seg_id)
          .then(|| u32::try_from(next_seg_id).ok())
          .flatten()
          .map(|sid| (sid, self.state.seg_gen(sid)))
          .filter(|&(sid, seg_gen)| pin_table.pin_count(sid, seg_gen) == 0)
      });
    let got_pick_free =
      self
        .state
        .select_free_seg(active_seg_id, next_seg_id, usable_segs, &pin_table);
    if got_pick_free != expected_pick_free {
      return Err(format!(
        "select_free_seg mismatch: got {got_pick_free:?}, expected {expected_pick_free:?}"
      ));
    }

    let mut cands: Vec<SegMetaEntry> = self
      .state
      .seg_table
      .values()
      .copied()
      .filter(|e| {
        u64::from(e.seg_id) != active_seg_id
          && u64::from(e.seg_id) < usable_segs
          && victim_seg_key(e).is_some()
      })
      .collect();
    cands.sort_unstable_by_key(|e| {
      let rank = victim_seg_key(e).map_or(u8::MAX, |k| k.0);
      (
        rank,
        u8::from(pin_table.pin_count(e.seg_id, e.seg_gen) > 0),
        e.live_bytes,
        e.live_count,
        e.seg_gen,
        e.seg_id,
      )
    });
    let skipped = HashSet::default();
    let got_victim = self.state.select_next_victim(
      VictimQuery {
        active_seg_id,
        usable_segs,
        wait_for_pins: false,
      },
      &pin_table,
      &skipped,
    );
    let expected_unpinned = cands
      .iter()
      .copied()
      .find(|e| pin_table.pin_count(e.seg_id, e.seg_gen) == 0);
    let expected_victim = match expected_unpinned {
      Some(entry) => VictimPick::Ready(entry),
      None => cands
        .first()
        .copied()
        .map_or(VictimPick::None, VictimPick::OnlyPinned),
    };
    if got_victim != expected_victim {
      return Err(format!(
        "select_next_victim mismatch: got {got_victim:?}, expected {expected_victim:?}"
      ));
    }
    Ok(())
  }
}
