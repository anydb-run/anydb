//! Loop-side mount watch table backed by [`hio_slab::BroadcastWatchTable`].

#[cfg(feature = "test-support")]
use std::{cell::Cell, rc::Rc};
use std::{sync::atomic::Ordering as AtomicOrdering, task::Waker};

use hio_slab::{BroadcastWatchTable, ReadyKey, wait::WaitId};
use hio_trait::IoResult;
use windows_sys::Win32::Foundation::HANDLE;

use super::cm::MountNotify;

/// Mount watch handles and the shared volume notification of one loop.
pub(crate) struct MountState {
  /// Dense generation-tagged slot of every open watch.
  table: BroadcastWatchTable,
  /// Live registration, present while at least one watch is open.
  notify: Option<MountNotify>,
  /// Notifications this loop harvested.
  generation: u64,
  /// Accepted posts this loop already accounted for.
  post_seen: u64,
  /// Refused posts this loop already accounted for.
  lost_seen: u64,
  /// Notification registrations this loop unregistered.
  #[cfg(feature = "test-support")]
  unregister_cnt: Rc<Cell<u64>>,
}

impl MountState {
  /// Creates a table without a registration.
  pub(crate) fn new() -> Self {
    Self {
      table: BroadcastWatchTable::new(),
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
  fn release_if_idle(&mut self) -> Option<MountNotify> {
    if self.table.is_empty() {
      self.notify.take()
    } else {
      None
    }
  }

  /// Reserves one identifier in [`BroadcastWatchTable`].
  ///
  /// The slot starts dirty so the first poll of the watch takes the full
  /// snapshot without waiting for a notification.
  pub(super) fn alloc_id(&mut self) -> usize {
    self.table.alloc(true, self.generation).encode() as usize
  }

  /// Detaches the slot of `id` and releases the registration when it was last.
  pub(super) fn close(&mut self, id: usize, out_waker_li: &mut Vec<Waker>) -> Option<MountNotify> {
    let _ = self.table.remove(ReadyKey::decode(id as u64), out_waker_li);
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
    self
      .table
      .restore_dirty(ReadyKey::decode(id as u64), missed, out_waker_li);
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
    let backlog = posted.wrapping_sub(self.post_seen);
    let missed = lost != self.lost_seen || backlog > 1;
    self.post_seen = posted;
    self.lost_seen = lost;
    self.table.broadcast_dirty(missed, out_waker_li);
  }

  /// Consumes one pending notification of `id`, reporting `(missed, taken_gen)`.
  pub(super) fn take_notify(&mut self, id: usize) -> Option<(bool, u64)> {
    self
      .table
      .take_dirty_stamp(ReadyKey::decode(id as u64), self.generation)
  }

  /// Advances `seen_gen` monotonically after a snapshot commits.
  pub(super) fn commit_notify(&mut self, id: usize, taken_gen: u64) {
    self
      .table
      .commit_stamp(ReadyKey::decode(id as u64), taken_gen);
  }

  /// Parks `waker` under `wait_id` in the slot of `id`.
  pub(super) fn park_waker(
    &mut self,
    id: usize,
    wait_id: WaitId,
    waker: &Waker,
  ) -> Option<(WaitId, Option<Waker>)> {
    self.table.park(ReadyKey::decode(id as u64), wait_id, waker)
  }

  /// Removes the registration `wait_id` of the slot `id`.
  pub(super) fn cancel_waker(&mut self, id: usize, wait_id: WaitId) -> Option<Waker> {
    self.table.cancel(ReadyKey::decode(id as u64), wait_id)
  }
}
