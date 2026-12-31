//! Loop-side mount watch table.

#[cfg(feature = "test-support")]
use std::{cell::Cell, rc::Rc};
use std::{sync::atomic::Ordering as AtomicOrdering, task::Waker};

use hio_slab::{
  GenSlab, ReadyKey,
  wait::{WaitId, WaitSet},
};
use hio_trait::IoResult;
use windows_sys::Win32::Foundation::HANDLE;

use super::cm::MountNotify;

/// One open mount watch waiting on the loop.
pub(super) struct MountSlot {
  /// A notification arrived since the last poll.
  dirty: bool,
  /// Notification generation this watch observed last.
  seen_gen: u64,
  /// A notification was lost or several arrived behind one poll.
  missed: bool,
  /// Tasks waiting for the next notification.
  ///
  /// One watch handle may be awaited by several tasks at once; every wait owns
  /// its own [`WaitId`], so a cancellation removes exactly its registration and
  /// never the registration of a concurrent wait.
  wait: WaitSet,
}

/// Mount watch handles and the shared volume notification of one loop.
pub(crate) struct MountState {
  /// Dense generation-tagged slot of every open watch.
  slab: GenSlab<MountSlot>,
  /// Live registration, present while at least one watch is open.
  notify: Option<MountNotify>,
  /// Notifications this loop harvested.
  generation: u64,
  /// Accepted posts this loop already accounted for.
  post_seen: u64,
  /// Refused posts this loop already accounted for.
  lost_seen: u64,
  /// Notification registrations this loop unregistered.
  ///
  /// A test-support probe reads it from a parked waker destructor to pin the
  /// close order: the registration must be gone before any user waker drops.
  #[cfg(feature = "test-support")]
  unregister_cnt: Rc<Cell<u64>>,
}

impl MountState {
  /// Creates a table without a registration.
  pub(crate) fn new() -> Self {
    Self {
      slab: GenSlab::new(),
      notify: None,
      generation: 0,
      post_seen: 0,
      lost_seen: 0,
      #[cfg(feature = "test-support")]
      unregister_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Opens the volume notification when this is the first watch.
  pub(super) fn ensure_notify(&mut self, iocp: HANDLE) -> IoResult<()> {
    if self.notify.is_none() {
      #[cfg(feature = "test-support")]
      let notify = MountNotify::open(iocp, Rc::clone(&self.unregister_cnt))?;
      #[cfg(not(feature = "test-support"))]
      let notify = MountNotify::open(iocp)?;
      self.notify = Some(notify);
      self.post_seen = 0;
      self.lost_seen = 0;
    }
    Ok(())
  }

  /// Takes the volume notification once the last watch disappeared.
  ///
  /// The registration is handed back instead of being dropped here, so the
  /// caller can drop it after releasing `RefMut<DriverInner>` and
  /// `CM_Unregister_Notification` never runs while the loop cell is borrowed.
  fn release_if_idle(&mut self) -> Option<MountNotify> {
    if self.slab.is_empty() {
      self.notify.take()
    } else {
      None
    }
  }

  /// Reserves one identifier in [`MountSlot`] state.
  ///
  /// The slot starts dirty so the first poll of the watch takes the full
  /// snapshot without waiting for a notification.
  pub(super) fn alloc_id(&mut self) -> usize {
    let key = self.slab.insert(MountSlot {
      dirty: true,
      seen_gen: self.generation,
      missed: false,
      wait: WaitSet::new(),
    });
    key.encode() as usize
  }

  /// Removes the slot of `id` and returns it.
  #[inline]
  fn remove(&mut self, id: usize) -> Option<MountSlot> {
    self.slab.remove(ReadyKey::decode(id as u64))
  }

  /// Detaches the slot of `id` and releases the registration when it was last.
  ///
  /// Every parked wait is moved to `out_waker_li` and the registration is
  /// handed back instead of being dropped here: the caller drops the
  /// registration first, then the wakers, all after releasing the loop cell, so
  /// neither `CM_Unregister_Notification` nor a user waker destructor runs
  /// while the driver is borrowed.
  pub(super) fn close(&mut self, id: usize, out_waker_li: &mut Vec<Waker>) -> Option<MountNotify> {
    if let Some(mut slot) = self.remove(id) {
      slot.wait.drain(out_waker_li);
    }
    self.release_if_idle()
  }

  /// Whether this loop holds a live volume notification registration.
  #[cfg(feature = "test-support")]
  #[inline]
  pub(super) fn is_active(&self) -> bool {
    self.notify.is_some()
  }

  /// Notification registrations this loop unregistered so far.
  #[cfg(feature = "test-support")]
  #[inline]
  pub(super) fn unregister_cnt(&self) -> u64 {
    self.unregister_cnt.get()
  }

  /// Restores a consumed notification and wakes every concurrent waiter.
  pub(super) fn restore_pending(&mut self, id: usize, missed: bool, out_waker_li: &mut Vec<Waker>) {
    let Some(slot) = self.slab.get_mut(ReadyKey::decode(id as u64)) else {
      return;
    };
    if missed {
      slot.missed = true;
    }
    slot.dirty = true;
    slot.wait.drain(out_waker_li);
  }

  /// Records one harvested notification and raises every waiter.
  pub(crate) fn on_notify(&mut self, out_waker_li: &mut Vec<Waker>) {
    self.generation = self.generation.wrapping_add(1);
    let (posted, lost) = self.notify.as_ref().map_or((0u64, 0u64), |notify| {
      (
        notify.ctx.post_cnt.load(AtomicOrdering::Acquire),
        notify.ctx.lost_cnt.load(AtomicOrdering::Acquire),
      )
    });
    // Every accepted post becomes one record, so more accepted posts than the
    // one being harvested means further records are already queued behind it:
    // the watch has fallen behind this burst. A refused post is a dropped
    // record, which is an overflow by itself.
    let backlog = posted.wrapping_sub(self.post_seen);
    let missed = lost != self.lost_seen || backlog > 1;
    self.post_seen = posted;
    self.lost_seen = lost;
    for slot in self.slab.iter_mut().map(|(_, slot)| slot) {
      slot.dirty = true;
      if missed {
        slot.missed = true;
      }
      slot.wait.drain(out_waker_li);
    }
  }

  /// Consumes one pending notification of `id`, reporting `(missed, taken_gen)`.
  ///
  /// `seen_gen` only advances when [`Self::commit_notify`] persists the
  /// snapshot, so repeated cancelled offloads fold into an overflow once a later
  /// notification lands before any snapshot commits. `None` means the watch has
  /// nothing to diff, which is also what a vanished slot reports.
  pub(super) fn take_notify(&mut self, id: usize) -> Option<(bool, u64)> {
    let slot = self.slab.get_mut(ReadyKey::decode(id as u64))?;
    if !slot.dirty {
      return None;
    }
    slot.dirty = false;
    let delta = self.generation.wrapping_sub(slot.seen_gen);
    let missed = slot.missed || delta > 1;
    slot.missed = false;
    Some((missed, self.generation))
  }

  /// Advances `seen_gen` monotonically after a snapshot commits.
  ///
  /// Concurrent waits can finish out of order, so an older `taken_gen` never
  /// rewinds `seen_gen`.
  pub(super) fn commit_notify(&mut self, id: usize, taken_gen: u64) {
    let Some(slot) = self.slab.get_mut(ReadyKey::decode(id as u64)) else {
      return;
    };
    if taken_gen != slot.seen_gen && taken_gen.wrapping_sub(slot.seen_gen) < (1u64 << 63) {
      slot.seen_gen = taken_gen;
    }
  }

  /// Parks `waker` under `wait_id` in the slot of `id`.
  ///
  /// Returns the id that now names the registration together with any waker it
  /// replaced, which the caller drops after releasing the driver borrow. `None`
  /// means the slot vanished before the poll, which the caller reports as a
  /// closed handle.
  pub(super) fn park_waker(
    &mut self,
    id: usize,
    wait_id: WaitId,
    waker: &Waker,
  ) -> Option<(WaitId, Option<Waker>)> {
    let slot = self.slab.get_mut(ReadyKey::decode(id as u64))?;
    Some(slot.wait.park(wait_id, waker))
  }

  /// Removes the registration `wait_id` of the slot `id`.
  ///
  /// A stale token removes nothing, so a wait cancelled after a notification
  /// drained the slot never disturbs a later waiter that reused its slot.
  pub(super) fn cancel_waker(&mut self, id: usize, wait_id: WaitId) -> Option<Waker> {
    self
      .slab
      .get_mut(ReadyKey::decode(id as u64))?
      .wait
      .remove(wait_id)
  }
}
