//! Paged slot table and the per-slot device result buffer.

use alloc::{boxed::Box, vec::Vec};
#[cfg(feature = "fs")]
use core::cell::UnsafeCell;
#[cfg(feature = "fs")]
use core::mem::MaybeUninit;
#[cfg(feature = "fs")]
use core::ptr::{from_mut, from_ref};
use core::{
  any::Any,
  task::{Poll, Waker},
};

use hio_slab::{CompleteAction, InFlightSlot, PagedSlab, SlotKey, SlotState};
use hio_trait::IoResult;

#[cfg(feature = "fs")]
use super::item::BARE_OUT_BYTE;
use crate::error::BareError;

/// Result buffer a device writes through the descriptor.
///
/// The buffer is boxed with an explicit alignment and an [`UnsafeCell`] inside,
/// so its heap address stays fixed when the owning `Box` moves and the device
/// owns the bytes. No `&[MaybeUninit<u8>]` over the device's write target is
/// ever created.
#[cfg(feature = "fs")]
#[repr(align(16))]
pub(super) struct BareOutBuf(UnsafeCell<[MaybeUninit<u8>; BARE_OUT_BYTE]>);

#[cfg(feature = "fs")]
impl BareOutBuf {
  fn new() -> Self {
    Self(UnsafeCell::new([MaybeUninit::uninit(); BARE_OUT_BYTE]))
  }

  /// Raw pointer to the result cell the device writes.
  ///
  /// # Safety
  ///
  /// `out` must address a live buffer.
  ///
  /// [`UnsafeCell::get`] yields a pointer over the interior-mutable cell, so no
  /// intermediate shared or exclusive reference over the device-owned bytes is
  /// created while a descriptor is in flight.
  #[inline]
  pub(super) unsafe fn head(out: *mut Self) -> *mut [MaybeUninit<u8>; BARE_OUT_BYTE] {
    // SAFETY: the caller guarantees `out` addresses a live buffer, and only the
    // address of the interior-mutable cell is formed.
    unsafe { (*out).0.get() }
  }
}

/// Outcome of matching one completion against the slot table.
pub(super) enum BareMatch {
  /// The completion armed the slot and optionally retired a waker.
  Done(Option<Waker>),
  /// The slot already held a completion.
  Duplicate,
  /// No live slot owns the key.
  Stale,
  /// The completion freed an orphan left by a cancelled future.
  Orphaned,
}

/// Poll result of one slot; `None` means the key owns no pollable slot.
pub(super) type SlotPoll = Option<Poll<(i32, u32)>>;

/// One slot poll and the waker it displaced, for the caller to drop after the
/// table borrow ends.
pub(super) type SlotPollOut = (SlotPoll, Option<Waker>);

/// Device slot table built on [`PagedSlab`].
///
/// `PagedSlab` owns the 64-byte in-flight slots, their generations and the
/// reclaimable 4KB pages; this table only tracks the requested capacity and the
/// result buffer every slot index hands to the device.
pub(super) struct BareSlotTable {
  slab: PagedSlab,
  /// Result buffer of every slot index ever handed out.
  #[cfg(feature = "fs")]
  out_li: Vec<Option<Box<BareOutBuf>>>,
  cap: usize,
}

impl BareSlotTable {
  pub(super) fn with_cap(cap: usize) -> Self {
    Self {
      slab: PagedSlab::new(),
      #[cfg(feature = "fs")]
      out_li: Vec::new(),
      cap,
    }
  }

  /// Returns the result buffer of `idx`, allocating it on first use.
  ///
  /// The `Box` keeps the buffer at a fixed heap address while the slot is in
  /// flight; the returned pointer is valid until the index is truncated away.
  #[cfg(feature = "fs")]
  pub(super) fn ensure_out(&mut self, idx: u32) -> *mut BareOutBuf {
    let idx = idx as usize;
    if self.out_li.len() <= idx {
      self.out_li.resize_with(idx + 1, || None);
    }
    let out = self.out_li[idx].get_or_insert_with(|| Box::new(BareOutBuf::new()));
    from_mut(out.as_mut())
  }

  pub(super) fn alloc(&mut self) -> IoResult<u64> {
    if self.slab.live_slot_cnt() >= self.cap {
      return Err(BareError::SlotExhausted.into());
    }
    let key = self.slab.alloc(0, 0);
    Ok(key.encode())
  }

  fn get_mut(&mut self, key: u64) -> Option<&mut InFlightSlot> {
    self.slab.get_checked_mut(SlotKey::decode(key))
  }

  /// Raw pointer to the result cell of the live slot behind `key`.
  #[cfg(feature = "fs")]
  pub(super) fn out_head(&self, key: u64) -> Option<*mut [MaybeUninit<u8>; BARE_OUT_BYTE]> {
    let slot_key = SlotKey::decode(key);
    self.slab.get_checked(slot_key)?;
    let out = self.out_li.get(slot_key.idx as usize)?.as_ref()?;
    // SAFETY: `out` came from `ensure_out`, the `Box` owns it until the index is
    // truncated, and the key resolved to a live slot.
    Some(unsafe { BareOutBuf::head(from_ref(out.as_ref()).cast_mut()) })
  }

  /// Matches one completion against a live slot.
  pub(super) fn complete(&mut self, key: u64, res: i32, flag: u32) -> BareMatch {
    let slot_key = SlotKey::decode(key);
    let Some(slot) = self.slab.get_checked_mut(slot_key) else {
      return BareMatch::Stale;
    };
    if slot.state() == SlotState::Completed {
      return BareMatch::Duplicate;
    }
    let action = slot.complete(res, flag, false);
    match action {
      CompleteAction::Wake(waker) => BareMatch::Done(Some(waker)),
      CompleteAction::ReleaseSlot => {
        self.slab.free(slot_key);
        BareMatch::Orphaned
      }
      CompleteAction::None => BareMatch::Done(None),
    }
  }

  /// Cancels one operation, keeping its buffer when the board already took the
  /// descriptor.
  ///
  /// A descriptor still in a driver queue is removed and released at once. One
  /// already drained by the board may still be in flight, so the slot becomes an
  /// orphan that keeps the payload alive and frees the slot when the completion
  /// arrives. Every payload that is not handed to the slot is moved into
  /// `drop_li` for the caller to drop after the borrow ends. Returns the slot
  /// waker, which the caller drops after releasing the table borrow: a waker
  /// destructor is user code and may re-enter the driver.
  pub(super) fn cancel(
    &mut self,
    key: u64,
    payload: Option<Box<dyn Any>>,
    in_queue: bool,
    drop_li: &mut Vec<Box<dyn Any>>,
  ) -> Option<Waker> {
    let slot_key = SlotKey::decode(key);
    let Some(state) = self.slab.get_checked(slot_key).map(InFlightSlot::state) else {
      drop_li.extend(payload);
      return None;
    };
    if in_queue
      || matches!(
        state,
        SlotState::Completed | SlotState::Orphan | SlotState::OrphanNotif
      )
    {
      drop_li.extend(payload);
      // A queued descriptor can still be `Waiting`, so its waker leaves with
      // the release instead of dropping under the borrow.
      return self.slab.free_take_waker(slot_key).1;
    }
    let (released, displaced) = match self.slab.get_checked_mut(slot_key) {
      Some(slot) => match payload {
        Some(payload) => slot.abandon(payload),
        None => slot.abandon_keep_ctx(),
      },
      None => {
        drop_li.extend(payload);
        return None;
      }
    };
    if released {
      self.slab.free(slot_key);
    }
    displaced
  }

  /// Polls one slot, registering `waker` while the operation is in flight.
  ///
  /// The second item is the waker displaced by this registration: the caller
  /// must drop it after releasing the table borrow, because a waker destructor
  /// is user code and may re-enter the driver.
  pub(super) fn poll(&mut self, key: u64, waker: &Waker) -> SlotPollOut {
    let Some(slot) = self.get_mut(key) else {
      return (None, None);
    };
    let state = slot.state();
    if matches!(
      state,
      SlotState::Free | SlotState::Orphan | SlotState::OrphanNotif
    ) {
      return (None, None);
    }
    if state == SlotState::Completed {
      return (slot.take_result().map(Poll::Ready), None);
    }
    (Some(Poll::Pending), slot.register_waker(waker))
  }

  /// Frees one slot, releasing any payload it still keeps alive.
  pub(super) fn release(&mut self, key: u64) {
    self.slab.free(SlotKey::decode(key));
  }

  /// Moves every parked waiter of the live slots into `out_li`.
  pub(super) fn take_waker_li(&mut self, out_li: &mut Vec<Waker>) {
    self.slab.take_waker_li(out_li);
  }

  pub(super) fn live_cnt(&self) -> usize {
    self.slab.live_slot_cnt()
  }

  /// Whether an idle pass could release a page or trim the result-buffer table.
  pub(super) fn has_dirty_reclaim(&self) -> bool {
    #[cfg(feature = "fs")]
    {
      let keep = self.slab.live_max_idx().map_or(0, |idx| idx as usize + 1);
      if self.out_li.len() > keep {
        return true;
      }
    }
    self.slab.has_reclaimable()
  }

  /// Releases fully free pages above the current live water mark and trims the
  /// result-buffer table back to the highest live slot.
  ///
  /// Slot indices are handed out lowest-first, so no later allocation can name an
  /// index above the current live maximum plus one: the trailing buffers are safe
  /// to free, and the table stops growing with the historical peak instead of the
  /// index the busiest period reached.
  pub(super) fn reclaim_idle(&mut self, now_ns: u64) {
    self.slab.reclaim_idle(now_ns);
    #[cfg(feature = "fs")]
    {
      let keep = self.slab.live_max_idx().map_or(0, |idx| idx as usize + 1);
      self.out_li.truncate(keep);
    }
  }
}
