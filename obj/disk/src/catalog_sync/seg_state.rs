//! Ordered in-memory segment lifecycle indexes backing O(log S) rotation and victim selection.

use std::collections::BTreeSet;

use anydb_spi_obj::{ObjErr, ObjResult};
use ihash::{HashMap, HashSet};

use crate::{
  catalog::{ActiveSegBoundary, CatalogEntry, CatalogLsm, SegLifecycleState, SegMetaEntry},
  seg_io::FRAME_HEADER_LEN,
  seg_pin::SegPinTable,
};

mod check;

pub use check::SegIndexCheck;

/// Ordered key for reusable `Free` segments: `(seg_gen, seg_id)`.
pub(crate) type FreeSegKey = (u64, u32);

/// Ordered key for reclaimable sealed/evacuating/draining segments:
/// `(state_rank, live_bytes, live_count, seg_gen, seg_id)`.
pub(crate) type VictimSegKey = (u8, u64, u64, u64, u32);

#[inline]
pub(super) const fn trunc_u32(val: u64) -> u32 {
  if val > u32::MAX as u64 {
    u32::MAX
  } else {
    val as u32
  }
}

#[inline]
pub(super) const fn corrupt(expected: u64, actual: u64) -> ObjErr {
  ObjErr::Corrupt {
    expected: trunc_u32(expected),
    actual: trunc_u32(actual),
  }
}

/// Computes the victim selection sort key for reclaimable segments.
#[inline]
pub(crate) const fn victim_seg_key(entry: &SegMetaEntry) -> Option<VictimSegKey> {
  let rank = match entry.state {
    SegLifecycleState::Draining => 0,
    SegLifecycleState::Evacuating => 1,
    SegLifecycleState::Sealed if entry.live_count == 0 && entry.live_bytes == 0 => 2,
    SegLifecycleState::Sealed => 3,
    SegLifecycleState::Free | SegLifecycleState::Active => return None,
  };
  Some((
    rank,
    entry.live_bytes,
    entry.live_count,
    entry.seg_gen,
    entry.seg_id,
  ))
}

/// Live-accounting parameters passed to [`SegLsmState::record_relocate`].
pub(crate) struct RelocateAcct {
  pub(crate) old_seg_id: u32,
  pub(crate) old_seg_gen: u64,
  pub(crate) new_seg_id: u32,
  pub(crate) new_seg_gen: u64,
  pub(crate) frame_end: u64,
  pub(crate) frame_len: u64,
}

/// Selection bounds passed to [`SegLsmState::select_next_victim`].
#[derive(Clone, Copy)]
pub(crate) struct VictimQuery {
  pub(crate) active_seg_id: u64,
  pub(crate) usable_segs: u64,
  pub(crate) wait_for_pins: bool,
}

/// Result of querying the next victim candidate from `victim_idx`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VictimPick {
  Ready(SegMetaEntry),
  OnlyPinned(SegMetaEntry),
  None,
}

/// In-memory segment lifecycle & active-boundary state synchronized with `catalog.man` + WAL.
#[derive(Default)]
pub(crate) struct SegLsmState {
  /// Currently open active append segment boundary (`seg_id`, `seg_gen`, `start_off`, `commit_off`).
  pub(crate) active_boundary: Option<ActiveSegBoundary>,
  /// Per-segment lifecycle metadata table keyed by `seg_id`.
  pub(crate) seg_table: HashMap<u32, SegMetaEntry>,
  /// Uncheckpointed sealed segment committed end boundaries (`seg_id -> (seg_gen, end_off)`).
  pub(crate) sealed_committed_end: HashMap<u32, (u64, u64)>,
  /// Ordered index of `Free` segments keyed by `(seg_gen, seg_id)`.
  free_idx: BTreeSet<FreeSegKey>,
  /// Ordered index of reclaimable segments keyed by `(state_rank, live_bytes, live_count, seg_gen, seg_id)`.
  victim_idx: BTreeSet<VictimSegKey>,
  /// Segments mutated since the last committed catalog checkpoint.
  dirty_segs: HashSet<u32>,
  /// Known usable segment upper bound keeping `free_in_bounds_count` O(1).
  usable_segs: Option<u64>,
  /// Exact count of `free_idx` entries with `seg_id < usable_segs` (or all when `usable_segs` is `None`).
  free_in_bounds_count: usize,
  /// In-memory segments awaiting physical discard after `SegReclaimed` because old-gen pins were active.
  pending_discards: HashMap<u32, u64>,
}

impl SegLsmState {
  /// Initializes lifecycle state and ordered indexes from `lsm` and loaded segment entries.
  pub(crate) fn from_lsm(lsm: &CatalogLsm, seg_entries: &[SegMetaEntry]) -> Self {
    let mut state = Self::default();
    for entry in seg_entries {
      state.upsert_entry(*entry);
    }
    let active_boundary = lsm.active_boundary();
    if let Some(boundary) = active_boundary
      && !state.seg_table.contains_key(&boundary.seg_id)
    {
      state.upsert_entry(SegMetaEntry {
        seg_id: boundary.seg_id,
        seg_gen: boundary.seg_gen,
        state: SegLifecycleState::Active,
        live_bytes: 0,
        live_count: 0,
      });
    }
    state.active_boundary = active_boundary;
    state.clear_dirty();
    state
  }

  /// Drains and returns all dirty segment entries recorded since the last checkpoint.
  pub(crate) fn take_dirty_entries(&mut self) -> Vec<SegMetaEntry> {
    self
      .dirty_segs
      .drain()
      .filter_map(|seg_id| self.seg_table.get(&seg_id).copied())
      .collect()
  }

  /// Re-marks entries as dirty if persisting them failed before manifest switch.
  pub(crate) fn restore_dirty(&mut self, entries: &[SegMetaEntry]) {
    for entry in entries {
      self.dirty_segs.insert(entry.seg_id);
    }
  }

  /// Returns a snapshot vector of every tracked segment entry (unsorted).
  pub(crate) fn all_entries(&self) -> Vec<SegMetaEntry> {
    self.seg_table.values().copied().collect()
  }

  /// Returns the number of segments mutated since the last checkpoint.
  #[inline]
  pub(crate) fn dirty_count(&self) -> usize {
    self.dirty_segs.len()
  }

  /// Clears the dirty segment set after checkpoint metadata is durably committed.
  #[inline]
  pub(crate) fn clear_dirty(&mut self) {
    self.dirty_segs.clear();
  }

  #[inline]
  const fn in_usable_bounds(usable_segs: Option<u64>, seg_id: u32) -> bool {
    match usable_segs {
      Some(cap) => (seg_id as u64) < cap,
      None => true,
    }
  }

  fn index_entry(&mut self, entry: &SegMetaEntry) {
    if entry.state == SegLifecycleState::Free {
      if self.free_idx.insert((entry.seg_gen, entry.seg_id))
        && Self::in_usable_bounds(self.usable_segs, entry.seg_id)
      {
        self.free_in_bounds_count = self.free_in_bounds_count.saturating_add(1);
      }
    } else if let Some(key) = victim_seg_key(entry) {
      self.victim_idx.insert(key);
    }
  }

  fn unindex_entry(&mut self, entry: &SegMetaEntry) {
    if entry.state == SegLifecycleState::Free {
      if self.free_idx.remove(&(entry.seg_gen, entry.seg_id))
        && Self::in_usable_bounds(self.usable_segs, entry.seg_id)
      {
        self.free_in_bounds_count = self.free_in_bounds_count.saturating_sub(1);
      }
    } else if let Some(key) = victim_seg_key(entry) {
      self.victim_idx.remove(&key);
    }
  }

  fn upsert_entry(&mut self, entry: SegMetaEntry) {
    let prev = self.seg_table.insert(entry.seg_id, entry);
    if prev.as_ref() == Some(&entry) {
      return;
    }
    if let Some(old) = prev {
      self.unindex_entry(&old);
    }
    self.index_entry(&entry);
    self.dirty_segs.insert(entry.seg_id);
  }

  /// Synchronizes the known `usable_segs` bound and updates the O(1) free counter when changed.
  pub(crate) fn set_usable_segs(&mut self, usable_segs: u64) {
    if self.usable_segs == Some(usable_segs) {
      return;
    }
    self.usable_segs = Some(usable_segs);
    self.free_in_bounds_count = self
      .free_idx
      .iter()
      .filter(|&&(_, seg_id)| u64::from(seg_id) < usable_segs)
      .count();
  }

  /// Returns the count of `Free` segments strictly below `usable_segs` (O(1) when bound matches).
  #[inline]
  pub(crate) fn free_count_within(&self, usable_segs: u64) -> usize {
    if self.usable_segs == Some(usable_segs) {
      return self.free_in_bounds_count;
    }
    self
      .free_idx
      .iter()
      .filter(|&&(_, seg_id)| u64::from(seg_id) < usable_segs)
      .count()
  }

  /// Records a reclaimed segment awaiting physical discard once pins on `old_gen` drain.
  pub(crate) fn insert_pending_discard(&mut self, seg_id: u32, old_gen: u64) {
    self
      .pending_discards
      .entry(seg_id)
      .and_modify(|cur| *cur = (*cur).max(old_gen))
      .or_insert(old_gen);
  }

  /// Returns `(seg_id, old_gen)` pairs whose active pins have all drained.
  pub(crate) fn ready_pending_discards(&self, pin_table: &SegPinTable) -> Vec<(u32, u64)> {
    self
      .pending_discards
      .iter()
      .filter_map(|(&seg_id, &old_gen)| {
        (!pin_table.has_any_pin(seg_id)).then_some((seg_id, old_gen))
      })
      .collect()
  }

  /// Removes a pending discard entry once discarded or superseded.
  pub(crate) fn remove_pending_discard(&mut self, seg_id: u32, old_gen: u64) {
    if self
      .pending_discards
      .get(&seg_id)
      .is_some_and(|&cur| cur <= old_gen)
    {
      self.pending_discards.remove(&seg_id);
    }
  }

  /// Returns `true` when at least one pending discard has no active reader pins remaining.
  pub(crate) fn has_ready_pending_discard(&self, pin_table: &SegPinTable) -> bool {
    self
      .pending_discards
      .keys()
      .any(|&seg_id| !pin_table.has_any_pin(seg_id))
  }

  /// Counts pending-discard entries that are usable, `Free`, and not the active segment.
  pub(crate) fn pending_discard_free_count(&self, active_seg_id: u64, usable_segs: u64) -> usize {
    self
      .pending_discards
      .keys()
      .filter(|&&seg_id| {
        let sid = u64::from(seg_id);
        sid < usable_segs
          && sid != active_seg_id
          && self
            .seg_table
            .get(&seg_id)
            .is_some_and(|e| e.state == SegLifecycleState::Free)
      })
      .count()
  }

  /// Selects the minimum-`(seg_gen, seg_id)` unpinned `Free` segment, or the next tail slot.
  pub(crate) fn select_free_seg(
    &self,
    active_seg_id: u64,
    next_seg_id: u64,
    usable_segs: u64,
    pin_table: &SegPinTable,
  ) -> Option<(u32, u64)> {
    for &(seg_gen, seg_id) in &self.free_idx {
      if u64::from(seg_id) != active_seg_id
        && u64::from(seg_id) < usable_segs
        && !pin_table.has_any_pin(seg_id)
        && !self.pending_discards.contains_key(&seg_id)
      {
        return Some((seg_id, seg_gen));
      }
    }
    if next_seg_id < usable_segs
      && next_seg_id != active_seg_id
      && let Ok(next_u32) = u32::try_from(next_seg_id)
    {
      let next_gen = self.seg_gen(next_u32);
      if !pin_table.has_any_pin(next_u32) && !self.pending_discards.contains_key(&next_u32) {
        return Some((next_u32, next_gen));
      }
    }
    None
  }

  /// Picks the lowest-ranked reclaimable victim while skipping pinned segments on demand.
  pub(crate) fn select_next_victim(
    &self,
    query: VictimQuery,
    pin_table: &SegPinTable,
    skipped: &HashSet<u32>,
  ) -> VictimPick {
    let mut first_pinned: Option<SegMetaEntry> = None;
    for &(_, _, _, _, seg_id) in &self.victim_idx {
      if u64::from(seg_id) == query.active_seg_id
        || u64::from(seg_id) >= query.usable_segs
        || skipped.contains(&seg_id)
      {
        continue;
      }
      let Some(entry) = self.seg_table.get(&seg_id).copied() else {
        continue;
      };
      if !query.wait_for_pins && pin_table.pin_count(seg_id, entry.seg_gen) > 0 {
        first_pinned.get_or_insert(entry);
        continue;
      }
      return VictimPick::Ready(entry);
    }
    match first_pinned {
      Some(entry) => VictimPick::OnlyPinned(entry),
      None => VictimPick::None,
    }
  }

  /// Returns the segment generation recorded for `seg_id` (`0` if never allocated).
  #[inline]
  pub(crate) fn seg_gen(&self, seg_id: u32) -> u64 {
    self.seg_table.get(&seg_id).map_or(0, |e| e.seg_gen)
  }

  /// Returns the active generation for `seg_id`, preferring `active_boundary` when matched.
  #[inline]
  pub(crate) fn active_gen(&self, seg_id: u32) -> u64 {
    self
      .active_boundary
      .filter(|b| b.seg_id == seg_id)
      .map(|b| b.seg_gen)
      .unwrap_or_else(|| self.seg_gen(seg_id))
  }

  pub(crate) fn record_opened(
    &mut self,
    seg_id: u32,
    seg_gen: u64,
    start_off: u64,
  ) -> ObjResult<()> {
    if let Some(existing) = self.seg_table.get(&seg_id) {
      if existing.seg_gen > seg_gen {
        return Err(corrupt(existing.seg_gen, seg_gen));
      }
      if existing.seg_gen == seg_gen {
        match existing.state {
          SegLifecycleState::Free => {}
          SegLifecycleState::Active
            if self.active_boundary.is_some_and(|b| {
              b.seg_id == seg_id && b.seg_gen == seg_gen && b.start_off == start_off
            }) =>
          {
            return Ok(());
          }
          _ => {
            return Err(corrupt(
              SegLifecycleState::Free as u64,
              existing.state as u64,
            ));
          }
        }
      } else if existing.state != SegLifecycleState::Free {
        return Err(corrupt(
          SegLifecycleState::Free as u64,
          existing.state as u64,
        ));
      }
    }
    self.upsert_entry(SegMetaEntry {
      seg_id,
      seg_gen,
      state: SegLifecycleState::Active,
      live_bytes: 0,
      live_count: 0,
    });
    self.sealed_committed_end.remove(&seg_id);
    self.active_boundary = Some(ActiveSegBoundary {
      seg_id,
      seg_gen,
      start_off,
      commit_off: start_off,
    });
    Ok(())
  }

  pub(crate) fn record_sealed(&mut self, seg_id: u32, seg_gen: u64, end_off: u64) -> ObjResult<()> {
    let mut next = self
      .seg_table
      .get(&seg_id)
      .copied()
      .unwrap_or(SegMetaEntry {
        seg_id,
        seg_gen,
        state: SegLifecycleState::Sealed,
        live_bytes: 0,
        live_count: 0,
      });
    if next.seg_gen > seg_gen
      || (next.seg_gen == seg_gen
        && matches!(
          next.state,
          SegLifecycleState::Free | SegLifecycleState::Draining
        ))
    {
      return Err(corrupt(next.seg_gen, seg_gen));
    }
    next.seg_gen = seg_gen;
    next.state = SegLifecycleState::Sealed;
    self.upsert_entry(next);
    self.sealed_committed_end.insert(seg_id, (seg_gen, end_off));
    if self
      .active_boundary
      .is_some_and(|b| b.seg_id == seg_id && b.seg_gen == seg_gen)
    {
      self.active_boundary = None;
    }
    Ok(())
  }

  pub(crate) fn record_reclaimed(&mut self, seg_id: u32, new_gen: u64) -> ObjResult<()> {
    if let Some(existing) = self.seg_table.get(&seg_id) {
      if new_gen <= existing.seg_gen {
        return Err(corrupt(existing.seg_gen.saturating_add(1), new_gen));
      }
    } else if new_gen == 0 {
      return Err(corrupt(1, 0));
    }
    self.upsert_entry(SegMetaEntry {
      seg_id,
      seg_gen: new_gen,
      state: SegLifecycleState::Free,
      live_bytes: 0,
      live_count: 0,
    });
    self.sealed_committed_end.remove(&seg_id);
    if self
      .active_boundary
      .is_some_and(|b| b.seg_id == seg_id && b.seg_gen < new_gen)
    {
      self.active_boundary = None;
    }
    Ok(())
  }

  /// Transitions a `Sealed` or `Evacuating` segment to `Draining` and updates `victim_idx`.
  pub(crate) fn mark_draining(&mut self, seg_id: u32) -> bool {
    let Some(prev) = self.seg_table.get(&seg_id).copied() else {
      return false;
    };
    if !matches!(
      prev.state,
      SegLifecycleState::Sealed | SegLifecycleState::Evacuating
    ) {
      return false;
    }
    self.upsert_entry(SegMetaEntry {
      state: SegLifecycleState::Draining,
      ..prev
    });
    true
  }

  /// Transitions a `Sealed` segment to `Evacuating` and updates `victim_idx`.
  pub(crate) fn mark_evacuating(&mut self, seg_id: u32) -> bool {
    let Some(prev) = self.seg_table.get(&seg_id).copied() else {
      return false;
    };
    if prev.state != SegLifecycleState::Sealed {
      return false;
    }
    self.upsert_entry(SegMetaEntry {
      state: SegLifecycleState::Evacuating,
      ..prev
    });
    true
  }

  pub(crate) fn dec_prev_entry(&mut self, prev: Option<&CatalogEntry>) {
    let Some(old) = prev else {
      return;
    };
    if old.vol_id == 0 {
      return;
    }
    if let Ok(old_seg) = u32::try_from(old.vol_id - 1)
      && let Some(mut entry) = self.seg_table.get(&old_seg).copied()
    {
      let old_len = FRAME_HEADER_LEN
        .saturating_add(u64::from(old.key_len))
        .saturating_add(u64::from(old.stored_len));
      entry.live_count = entry.live_count.saturating_sub(1);
      entry.live_bytes = entry.live_bytes.saturating_sub(old_len);
      self.upsert_entry(entry);
    }
  }

  pub(crate) fn record_publish(&mut self, vol_id: u64, frame_end: u64, frame_len: u64) {
    if vol_id == 0 {
      return;
    }
    let seg_id_u64 = vol_id - 1;
    if let Some(boundary) = self.active_boundary.as_mut()
      && u64::from(boundary.seg_id) == seg_id_u64
    {
      boundary.commit_off = boundary.commit_off.max(frame_end);
    }
    if let Ok(seg_id) = u32::try_from(seg_id_u64) {
      let mut entry = self
        .seg_table
        .get(&seg_id)
        .copied()
        .unwrap_or(SegMetaEntry {
          seg_id,
          seg_gen: 0,
          state: SegLifecycleState::Active,
          live_bytes: 0,
          live_count: 0,
        });
      entry.live_count = entry.live_count.saturating_add(1);
      entry.live_bytes = entry.live_bytes.saturating_add(frame_len);
      self.upsert_entry(entry);
    }
  }

  pub(crate) fn record_relocate(&mut self, acct: RelocateAcct) -> ObjResult<()> {
    let old_updated = if let Some(old_entry) = self.seg_table.get(&acct.old_seg_id).copied() {
      if old_entry.seg_gen != acct.old_seg_gen {
        return Err(corrupt(old_entry.seg_gen, acct.old_seg_gen));
      }
      let mut next_old = old_entry;
      next_old.live_count = next_old.live_count.saturating_sub(1);
      next_old.live_bytes = next_old.live_bytes.saturating_sub(acct.frame_len);
      if next_old.state == SegLifecycleState::Sealed {
        next_old.state = SegLifecycleState::Evacuating;
      }
      Some(next_old)
    } else {
      None
    };

    let base_new = if acct.old_seg_id == acct.new_seg_id {
      old_updated
    } else {
      self.seg_table.get(&acct.new_seg_id).copied()
    };
    let mut next_new = base_new.unwrap_or(SegMetaEntry {
      seg_id: acct.new_seg_id,
      seg_gen: acct.new_seg_gen,
      state: SegLifecycleState::Active,
      live_bytes: 0,
      live_count: 0,
    });
    if next_new.seg_gen > acct.new_seg_gen {
      return Err(corrupt(next_new.seg_gen, acct.new_seg_gen));
    }
    next_new.seg_gen = acct.new_seg_gen;
    next_new.live_count = next_new.live_count.saturating_add(1);
    next_new.live_bytes = next_new.live_bytes.saturating_add(acct.frame_len);

    if let Some(old) = old_updated
      && acct.old_seg_id != acct.new_seg_id
    {
      self.upsert_entry(old);
    }
    self.upsert_entry(next_new);
    if let Some(boundary) = self.active_boundary.as_mut()
      && boundary.seg_id == acct.new_seg_id
      && boundary.seg_gen == acct.new_seg_gen
    {
      boundary.commit_off = boundary.commit_off.max(acct.frame_end);
    }
    Ok(())
  }
}
