//! Cross-thread wakeup storage shared by the future combinators and the
//! network wake sets.
//!
//! A parent task that drives many child futures inside one `poll_fn` hands each
//! child its own [`Waker`]. Because [`core::task::Waker`] is unconditionally
//! `Send + Sync`, a child may clone its waker and wake it from another core or a
//! blocking worker pool, so everything a waker can reach uses atomic reference
//! counting, atomic slot flags and one cold lock. Dropping the parent waker or
//! notifying it happens outside that lock, so a re-entrant waker cannot
//! deadlock.
//!
//! The ready queue, the slot flags and the `RawWaker` vtable live here once:
//! [`crate::comb`] drives its variable-length combinators with them, and
//! `hio_net` builds its `WakeSlot` / `LocalWakeSet` pair on the same
//! primitives.

#![expect(
  clippy::disallowed_types,
  reason = "waker-reachable state must be shared across threads because `Waker` is unconditionally Send + Sync"
)]

use alloc::{collections::VecDeque, sync::Arc, vec::Vec};
use core::{
  sync::atomic::{AtomicBool, Ordering},
  task::{RawWaker, RawWakerVTable, Waker},
};

use crate::cold_mutex::ColdMutex;

/// Parent waker and ready-slot queue of one wake set.
struct WakeHubState {
  /// Task waiting for any slot of this set.
  parent: Option<Waker>,
  /// Slot indices that woke since the parent was last polled.
  ready_li: VecDeque<usize>,
}

/// Shared wakeup hub behind one parent task and its child slots.
pub struct WakeHub {
  /// Parent waker and ready queue, reached from any thread a slot woke on.
  state: ColdMutex<WakeHubState>,
}

/// Handle alias shared by every slot of one wake hub.
pub type Hub = Arc<WakeHub>;

/// Handle alias owned beside the child future of one slot.
pub type Slot = Arc<SlotWake>;

impl WakeHub {
  /// Creates an empty hub whose ready queue pre-reserves `cap` entries.
  #[inline]
  pub fn new(cap: usize) -> Self {
    Self {
      state: ColdMutex::new(WakeHubState {
        parent: None,
        ready_li: VecDeque::with_capacity(cap),
      }),
    }
  }

  /// Stores `parent_waker` when it changed so the next slot wake notifies the
  /// parent task.
  ///
  /// The waker is cloned before the lock is taken and the displaced one is
  /// dropped after it was released, because both are user code.
  #[inline]
  pub fn arm_parent(&self, parent_waker: &Waker) {
    let same = self
      .state
      .lock()
      .parent
      .as_ref()
      .is_some_and(|cur| cur.will_wake(parent_waker));
    if same {
      return;
    }
    let cloned = parent_waker.clone();
    let displaced = self.state.lock().parent.replace(cloned);
    drop(displaced);
  }

  /// Appends `slot` to the ready queue and returns the parent waker to notify.
  #[inline]
  pub fn push_ready(&self, slot: usize) -> Option<Waker> {
    let mut state = self.state.lock();
    state.ready_li.push_back(slot);
    state.parent.take()
  }

  /// Pops the oldest ready slot index.
  #[inline]
  pub fn pop_ready(&self) -> Option<usize> {
    self.state.lock().ready_li.pop_front()
  }

  /// Moves every ready slot index into `out` and reports how many moved.
  #[inline]
  pub fn drain_into(&self, out: &mut Vec<usize>) -> usize {
    let mut state = self.state.lock();
    let before = out.len();
    while let Some(slot) = state.ready_li.pop_front() {
      out.push(slot);
    }
    out.len() - before
  }

  /// Drops every queued slot index and the armed parent waker.
  #[inline]
  pub fn clear(&self) {
    // The armed waker leaves the lock before it is dropped: its destructor is
    // user code and may enter this hub again.
    let displaced = {
      let mut state = self.state.lock();
      state.ready_li.clear();
      state.parent.take()
    };
    drop(displaced);
  }
}

/// Per-slot wake target of one child future.
pub struct SlotWake {
  /// Hub this slot reports its wake to.
  hub: Hub,
  /// Index of this slot inside the hub.
  slot: usize,
  /// Set while the slot is queued or already polled by the parent.
  queued: AtomicBool,
  /// Cleared when the owning future went away, so later wakes become no-ops.
  alive: AtomicBool,
}

impl SlotWake {
  /// Queues this slot once and notifies the parent task.
  fn wake_by_ref(&self) {
    if !self.alive.load(Ordering::Acquire) || self.queued.swap(true, Ordering::AcqRel) {
      return;
    }
    if let Some(parent) = self.hub.push_ready(self.slot) {
      parent.wake();
    }
  }

  /// Claims the queued flag, reporting whether this call set it.
  #[inline]
  pub fn try_mark_queued(&self) -> bool {
    self.alive.load(Ordering::Acquire) && !self.queued.swap(true, Ordering::AcqRel)
  }

  /// Marks the slot queued without reporting whether it already was.
  #[inline]
  pub fn mark_queued(&self) {
    let _ = self.queued.swap(true, Ordering::AcqRel);
  }

  /// Clears the queued flag immediately before the parent polls the child, so a
  /// wake arriving during the poll is queued again.
  #[inline]
  pub fn clear_queued(&self) {
    let _ = self.take_queued();
  }

  /// Claims the queued flag, reporting whether this entry was still queued.
  ///
  /// A scheduler that reuses slot indices uses this to reject stale ready-ring
  /// entries left behind by a retired slot.
  #[inline]
  pub fn take_queued(&self) -> bool {
    self.queued.swap(false, Ordering::AcqRel)
  }

  /// Marks the slot dead, turning every outstanding waker clone into a no-op.
  #[inline]
  pub fn mark_dead(&self) {
    self.alive.store(false, Ordering::Release);
  }
}

/// Shared `RawWaker` vtable of a slot target.
static SLOT_VTABLE: RawWakerVTable =
  RawWakerVTable::new(slot_clone, slot_wake, slot_wake_by_ref, slot_drop);

/// Clones a slot waker safely from any thread.
///
/// # Safety
///
/// `data` must be a non-null pointer produced by `Arc::into_raw` on a live
/// `SlotWake` whose strong count is at least one.
unsafe fn slot_clone(data: *const ()) -> RawWaker {
  let ptr = data.cast::<SlotWake>();
  // SAFETY: `data` came from `Arc::into_raw` on a live `SlotWake` whose strong
  // count stays >= 1 across this clone.
  unsafe { Arc::increment_strong_count(ptr) };
  RawWaker::new(data, &SLOT_VTABLE)
}

/// Wakes the target slot and consumes this waker's strong reference.
///
/// # Safety
///
/// `data` must own one strong `Arc<SlotWake>` reference created by
/// `Arc::into_raw`.
unsafe fn slot_wake(data: *const ()) {
  // SAFETY: `wake` consumes this waker's strong reference to `SlotWake`.
  let target = unsafe { Arc::from_raw(data.cast::<SlotWake>()) };
  target.wake_by_ref();
}

/// Wakes the target slot without consuming the waker.
///
/// # Safety
///
/// `data` must point to a live `SlotWake` whose strong count remains >= 1
/// across this call.
unsafe fn slot_wake_by_ref(data: *const ()) {
  // SAFETY: the caller keeps the waker alive during `wake_by_ref`, and the
  // target uses only atomic flags and the synchronized hub state.
  let target = unsafe { &*data.cast::<SlotWake>() };
  target.wake_by_ref();
}

/// Releases one strong reference to the target slot.
///
/// # Safety
///
/// `data` must own one strong `Arc<SlotWake>` reference created by
/// `Arc::into_raw`.
unsafe fn slot_drop(data: *const ()) {
  // SAFETY: `drop` releases one strong `Arc<SlotWake>` ownership created by
  // `Arc::into_raw`.
  drop(unsafe { Arc::from_raw(data.cast::<SlotWake>()) });
}

/// Creates a hub whose ready queue pre-reserves `cap` entries.
#[inline]
pub fn new_hub(cap: usize) -> Hub {
  Arc::new(WakeHub::new(cap))
}

/// Creates one slot bound to `slot` index together with its waker.
///
/// The queued flag starts clear, so a caller that polls the child right away
/// marks the slot queued and pushes it itself, while a caller that waits for the
/// first wake leaves the flags untouched.
pub fn new_slot(hub: &Hub, slot: usize) -> (Slot, Waker) {
  let target = Arc::new(SlotWake {
    hub: Arc::clone(hub),
    slot,
    queued: AtomicBool::new(false),
    alive: AtomicBool::new(true),
  });
  let raw = RawWaker::new(
    Arc::into_raw(Arc::clone(&target)).cast::<()>(),
    &SLOT_VTABLE,
  );
  // SAFETY: `SLOT_VTABLE` obeys the `RawWaker` clone, wake, wake_by_ref and drop
  // reference-counting contracts of `Arc<SlotWake>` across threads.
  let waker = unsafe { Waker::from_raw(raw) };
  (target, waker)
}
