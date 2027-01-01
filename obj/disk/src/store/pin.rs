//! Segment pin accessors, locked reclamation, and single-core background high-water reclaimer.

use std::{
  cell::{Cell, RefCell},
  rc::{Rc, Weak},
};

use anydb_spi_obj::{ObjErr, ObjResult, VolStore};
use hio_exec::{try_spawn_local, yield_now};
use hio_sync::Notify;
use ihash::HashSet;

use crate::{
  catalog_sync::{VictimPick, VictimQuery},
  seg_io::usable_seg_count,
  seg_pin::{SegPinGuard, SegPinTable},
  seg_reclaim::{
    ReclaimBudget, ReclaimStats, drain_ready_discards_locked, free_segment_count,
    reclaim_segments_with_deferred_locked,
  },
  store::DiskObjStore,
};

/// Computes the background reclamation high-water mark in free segments:
/// `max(2, usable_segs / 16).min(64)`.
#[inline]
pub(crate) fn bg_reclaim_high_water(usable_segs: u64) -> usize {
  usize::try_from((usable_segs / 16).clamp(2, 64)).unwrap_or(64)
}

/// Shared single-core control block between `DiskObjStore` and its background reclaim task.
pub(crate) struct BgReclaimState {
  notify: Notify,
  stopped: Cell<bool>,
  running: Cell<bool>,
  pub(crate) high_water: Cell<usize>,
  runs: Cell<u64>,
  err_cnt: Cell<u64>,
  last_err: RefCell<Option<String>>,
}

impl BgReclaimState {
  #[inline]
  pub(crate) fn new(high_water: usize) -> Self {
    Self {
      notify: Notify::new(),
      stopped: Cell::new(false),
      running: Cell::new(false),
      high_water: Cell::new(high_water),
      runs: Cell::new(0),
      err_cnt: Cell::new(0),
      last_err: RefCell::new(None),
    }
  }

  #[inline]
  pub(crate) fn stop(&self) {
    self.stopped.set(true);
    self.notify.notify_one();
  }
}

fn has_ready_bg_victim<V: VolStore>(
  store: &DiskObjStore<V>,
  state: &BgReclaimState,
  skipped: &HashSet<u32>,
) -> bool {
  let vm = store.vol_meta.borrow();
  let cat = store.catalog.borrow();
  if cat.seg_lsm.has_ready_pending_discard(&store.pin_table) {
    return true;
  }
  let usable_segs = usable_seg_count(store.vol.capacity_byte(), vm.seg_bytes);
  let hw = bg_reclaim_high_water(usable_segs);
  state.high_water.set(hw);
  let free = free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs);
  free < hw
    && matches!(
      cat.seg_lsm.select_next_victim(
        VictimQuery {
          active_seg_id: vm.active_seg_id,
          usable_segs,
          wait_for_pins: false,
        },
        &store.pin_table,
        skipped,
      ),
      VictimPick::Ready(_)
    )
}

async fn bg_reclaim_loop<V: VolStore + 'static>(
  weak: Weak<DiskObjStore<V>>,
  state: Rc<BgReclaimState>,
) {
  let empty_skipped = HashSet::default();
  loop {
    state.notify.notified().await;
    if state.stopped.get() || weak.strong_count() == 0 {
      break;
    }
    loop {
      if state.stopped.get() {
        break;
      }
      let Some(store) = weak.upgrade() else {
        break;
      };
      if !has_ready_bg_victim(&store, &state, &empty_skipped) {
        break;
      }
      let had_ready_discard = store
        .catalog
        .borrow()
        .seg_lsm
        .has_ready_pending_discard(&store.pin_table);
      let res = store.reclaim_segments(ReclaimBudget::default()).await;
      let keep_going = match res {
        Ok(stats) => {
          state.runs.set(state.runs.get().saturating_add(1));
          *state.last_err.borrow_mut() = None;
          (stats.segments_reclaimed > 0 || stats.partial_evacuations > 0 || had_ready_discard)
            && has_ready_bg_victim(&store, &state, &empty_skipped)
        }
        Err(err) => {
          state.err_cnt.set(state.err_cnt.get().saturating_add(1));
          *state.last_err.borrow_mut() = Some(err.to_string());
          false
        }
      };
      drop(store);
      if !keep_going {
        break;
      }
      yield_now().await;
    }
    if state.stopped.get() || weak.strong_count() == 0 {
      break;
    }
  }
  state.running.set(false);
}

impl<V: VolStore> Drop for DiskObjStore<V> {
  fn drop(&mut self) {
    self.invalidate_catalog_page_cache();
    self.bg_reclaim.stop();
    self.bg_compact.stop();
  }
}

impl<V: VolStore + 'static> DiskObjStore<V> {
  /// Enables the single-core background high-water segment reclaimer on the current `hio` runtime.
  ///
  /// Returns `true` when the background task is running (newly started or already active), and
  /// `false` when stopped or when no `hio` executor is entered on this thread.
  pub fn enable_bg_reclaimer(self: &Rc<Self>) -> bool {
    if self.bg_reclaim.running.get() {
      return true;
    }
    if self.bg_reclaim.stopped.get() {
      return false;
    }
    self.bg_reclaim.running.set(true);
    let state = Rc::clone(&self.bg_reclaim);
    let weak = Rc::downgrade(self);
    if try_spawn_local(bg_reclaim_loop(weak, state)).is_err() {
      self.bg_reclaim.running.set(false);
      return false;
    }
    let usable_segs = usable_seg_count(self.vol.capacity_byte(), self.vol_meta.borrow().seg_bytes);
    self.maybe_notify_bg_reclaim_locked(usable_segs);
    true
  }
}

impl<V: VolStore> DiskObjStore<V> {
  /// Borrows the per-segment reader pin table backing safe segment reclamation.
  #[must_use]
  pub fn pin_table(&self) -> &SegPinTable {
    &self.pin_table
  }

  /// Signals the background reclaimer task (if enabled) to exit cleanly.
  pub fn stop_bg_reclaimer(&self) {
    self.bg_reclaim.stop();
  }

  /// Returns the current background reclamation high-water mark in free segments.
  #[must_use]
  pub fn bg_reclaim_high_water(&self) -> usize {
    self.bg_reclaim.high_water.get()
  }

  /// Returns how many reclamation passes the background task has executed.
  #[must_use]
  pub fn bg_reclaim_runs(&self) -> u64 {
    self.bg_reclaim.runs.get()
  }

  /// Returns how many background segment reclamation passes failed.
  #[must_use]
  pub fn bg_reclaim_err_count(&self) -> u64 {
    self.bg_reclaim.err_cnt.get()
  }

  /// Returns the most recent background segment reclamation error message, if any.
  #[must_use]
  pub fn bg_reclaim_last_err(&self) -> Option<String> {
    self.bg_reclaim.last_err.borrow().clone()
  }

  /// Returns the current number of free segments (reusable `Free` plus tail slots).
  #[must_use]
  pub fn free_seg_count(&self) -> usize {
    let vm = self.vol_meta.borrow();
    let cat = self.catalog.borrow();
    let usable_segs = usable_seg_count(self.vol.capacity_byte(), vm.seg_bytes);
    free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs)
  }

  /// Updates `high_water` from `usable_segs` and wakes the background reclaimer when below it.
  pub(crate) fn maybe_notify_bg_reclaim_locked(&self, usable_segs: u64) {
    let hw = bg_reclaim_high_water(usable_segs);
    self.bg_reclaim.high_water.set(hw);
    if !self.bg_reclaim.running.get() || self.bg_reclaim.stopped.get() {
      return;
    }
    let free = {
      let vm = self.vol_meta.borrow();
      let cat = self.catalog.borrow();
      free_segment_count(&cat, vm.active_seg_id, vm.next_seg_id, usable_segs)
    };
    if free < hw {
      self.bg_reclaim.notify.notify_one();
    }
  }

  /// Runs one bounded segment reclamation pass, awaiting any deferred pin drains outside the lock.
  pub async fn reclaim_segments(&self, budget: ReclaimBudget) -> ObjResult<ReclaimStats> {
    let (stats, deferred) = {
      let _guard = self.acquire_write_lock_and_refresh().await?;
      if self.sync_group.staged.borrow().active {
        self.commit_staged_locked().await?;
      }
      reclaim_segments_with_deferred_locked(self, &self.pin_table, budget).await?
    };
    if deferred.is_empty() {
      return Ok(stats);
    }
    for (seg_id, old_gen) in deferred {
      self.pin_table.wait_drained(seg_id, old_gen).await;
    }
    let _guard = self.acquire_write_lock_and_refresh().await?;
    drain_ready_discards_locked(self, &self.pin_table).await?;
    Ok(stats)
  }

  /// Pins the segment referenced by a catalog `vol_id` (`seg_id + 1`) across read I/O.
  pub(crate) fn pin_seg_for_vol_id(&self, vol_id: u64) -> ObjResult<SegPinGuard> {
    if vol_id == 0 {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    let seg_id_u32 = u32::try_from(vol_id - 1).map_err(|_| ObjErr::Corrupt {
      expected: u32::MAX,
      actual: u32::MAX,
    })?;
    let seg_gen = self.catalog.borrow().seg_lsm.seg_gen(seg_id_u32);
    Ok(self.pin_table.pin(seg_id_u32, seg_gen))
  }
}
