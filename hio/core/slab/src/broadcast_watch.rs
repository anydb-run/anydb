//! Shared broadcast watch slot table for mount/namespace change listeners.
//!
//! Several platform drivers expose handles watching one shared namespace event
//! source (`epoll` `/proc/self/mountinfo`, Darwin `EVFILT_FS`, Windows
//! `CM_Register_Notification`). Each slot tracks a pending-dirty flag, a
//! monotonic event stamp, an optional overflow/error status, and a [`WaitSet`]
//! for concurrent callers awaiting the same handle.

use alloc::vec::Vec;
use core::task::Waker;

use crate::{
  GenSlab, ReadyKey,
  wait::{WaitId, WaitSet},
};

/// Outcome of polling a dirty-flag broadcast watch slot.
pub enum DirtyPoll {
  /// Slot is no longer live.
  Closed,
  /// A pending dirty notification was consumed.
  Dirty,
  /// Caller was parked under `WaitId`, returning any displaced waker to drop
  /// outside the owner borrow.
  Parked(WaitId, Option<Waker>),
}

/// Outcome of polling a slot against a caller's observed generation stamp.
pub enum GenPoll {
  /// Slot recorded a kernel error code that the caller should surface.
  Err(i32),
  /// Event generation already advanced past `observed_gen`.
  Changed,
  /// Caller was parked under `WaitId`, returning any displaced waker to drop
  /// outside the owner borrow.
  Parked(WaitId, Option<Waker>),
}

/// One open watch slot inside [`BroadcastWatchTable`].
struct BroadcastWatchSlot {
  dirty: bool,
  gen_stamp: u64,
  err_code: Option<i32>,
  missed: bool,
  wait: WaitSet,
}

/// Generation-keyed broadcast slot and waiter table for mount watch drivers.
pub struct BroadcastWatchTable {
  slab: GenSlab<BroadcastWatchSlot>,
}

impl Default for BroadcastWatchTable {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl BroadcastWatchTable {
  /// Creates an empty watch table.
  #[must_use]
  #[inline]
  pub const fn new() -> Self {
    Self {
      slab: GenSlab::new(),
    }
  }

  /// Reserves a slot initialized with `dirty` and `gen_stamp`.
  pub fn alloc(&mut self, dirty: bool, gen_stamp: u64) -> ReadyKey {
    self.slab.insert(BroadcastWatchSlot {
      dirty,
      gen_stamp,
      err_code: None,
      missed: false,
      wait: WaitSet::new(),
    })
  }

  /// Removes `key`, draining every parked waker into `out_waker_li`.
  ///
  /// Returns `true` when `key` named a live slot.
  pub fn remove(&mut self, key: ReadyKey, out_waker_li: &mut Vec<Waker>) -> bool {
    if let Some(mut slot) = self.slab.remove(key) {
      slot.wait.drain(out_waker_li);
      true
    } else {
      false
    }
  }

  /// Reports whether zero watch slots remain open.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.slab.is_empty()
  }

  /// Clears the dirty flag of `key` if it is still live.
  #[inline]
  pub fn clear_dirty(&mut self, key: ReadyKey) {
    if let Some(slot) = self.slab.get_mut(key) {
      slot.dirty = false;
    }
  }

  /// Returns the current event generation stamp of `key`, if live.
  #[inline]
  pub fn stamp(&self, key: ReadyKey) -> Option<u64> {
    self.slab.get(key).map(|slot| slot.gen_stamp)
  }

  /// Consumes a pending dirty notification on `key` or parks `waker` under `wait_id`.
  pub fn take_dirty_or_park(&mut self, key: ReadyKey, wait_id: WaitId, waker: &Waker) -> DirtyPoll {
    let Some(slot) = self.slab.get_mut(key) else {
      return DirtyPoll::Closed;
    };
    if slot.dirty {
      slot.dirty = false;
      return DirtyPoll::Dirty;
    }
    let (id, stale) = slot.wait.park(wait_id, waker);
    DirtyPoll::Parked(id, stale)
  }

  /// Polls `key` against `observed_gen` or parks `waker` under `wait_id`.
  ///
  /// Returns `None` when `key` is no longer live.
  pub fn poll_gen_or_park(
    &mut self,
    key: ReadyKey,
    observed_gen: u64,
    wait_id: WaitId,
    waker: &Waker,
  ) -> Option<GenPoll> {
    let slot = self.slab.get_mut(key)?;
    if let Some(code) = slot.err_code.take() {
      return Some(GenPoll::Err(code));
    }
    if slot.gen_stamp != observed_gen {
      return Some(GenPoll::Changed);
    }
    let (id, stale) = slot.wait.park(wait_id, waker);
    Some(GenPoll::Parked(id, stale))
  }

  /// Marks every live slot dirty (and optionally overflowed) and drains all waiters.
  pub fn broadcast_dirty(&mut self, missed: bool, out_waker_li: &mut Vec<Waker>) {
    for (_, slot) in self.slab.iter_mut() {
      slot.dirty = true;
      if missed {
        slot.missed = true;
      }
      slot.wait.drain(out_waker_li);
    }
  }

  /// Advances generation or records an error on every live slot and drains all waiters.
  pub fn broadcast_stamp_or_err(&mut self, err_code: Option<i32>, out_waker_li: &mut Vec<Waker>) {
    for (_, slot) in self.slab.iter_mut() {
      if let Some(code) = err_code {
        slot.err_code = Some(code);
      } else {
        slot.gen_stamp = slot.gen_stamp.wrapping_add(1);
      }
      slot.wait.drain(out_waker_li);
    }
  }

  /// Consumes one pending dirty flag for `key`, returning `(missed, cur_gen)`.
  pub fn take_dirty_stamp(&mut self, key: ReadyKey, cur_gen: u64) -> Option<(bool, u64)> {
    let slot = self.slab.get_mut(key)?;
    if !slot.dirty {
      return None;
    }
    slot.dirty = false;
    let delta = cur_gen.wrapping_sub(slot.gen_stamp);
    let missed = slot.missed || delta > 1;
    slot.missed = false;
    Some((missed, cur_gen))
  }

  /// Restores a consumed dirty flag and drains parked waiters for retry.
  pub fn restore_dirty(&mut self, key: ReadyKey, missed: bool, out_waker_li: &mut Vec<Waker>) {
    let Some(slot) = self.slab.get_mut(key) else {
      return;
    };
    if missed {
      slot.missed = true;
    }
    slot.dirty = true;
    slot.wait.drain(out_waker_li);
  }

  /// Advances `gen_stamp` monotonically to `taken_gen` after snapshot commit.
  pub fn commit_stamp(&mut self, key: ReadyKey, taken_gen: u64) {
    let Some(slot) = self.slab.get_mut(key) else {
      return;
    };
    if taken_gen != slot.gen_stamp && taken_gen.wrapping_sub(slot.gen_stamp) < (1u64 << 63) {
      slot.gen_stamp = taken_gen;
    }
  }

  /// Parks `waker` under `wait_id` on `key`, returning `None` if `key` vanished.
  pub fn park(
    &mut self,
    key: ReadyKey,
    wait_id: WaitId,
    waker: &Waker,
  ) -> Option<(WaitId, Option<Waker>)> {
    let slot = self.slab.get_mut(key)?;
    Some(slot.wait.park(wait_id, waker))
  }

  /// Removes registration `wait_id` from `key`, returning its waker to drop outside the borrow.
  pub fn cancel(&mut self, key: ReadyKey, wait_id: WaitId) -> Option<Waker> {
    self.slab.get_mut(key)?.wait.remove(wait_id)
  }
}
