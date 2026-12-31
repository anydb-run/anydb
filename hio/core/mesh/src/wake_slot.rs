//! Inline 1-byte Dekker wake slot shared by mesh inboxes and shard loops.
//!
//! A producer publishes its work first and then probes the slot state through
//! [`hio_queue::barrier::light_probe_u8`], so the steady state costs one atomic
//! load and no allocation. Only the cold consumer path clones a [`Waker`],
//! and only after [`hio_queue::barrier::heavy_barrier`] flushed the registration
//! against every producer.
//!
//! One slot serves both the cross-thread [`crate::MpscInbox`] consumer and the
//! per-shard loop waker, so the wake protocol exists once instead of once per
//! consumer shape.

use core::{
  cell::UnsafeCell,
  hint::spin_loop,
  sync::atomic::{AtomicU8, Ordering},
  task::Waker,
};

use hio_queue::barrier::{heavy_barrier, light_probe_u8};

/// No consumer waker is armed.
const WAKER_EMPTY: u8 = 0;
/// The single consumer is installing or updating the waker slot.
const WAKER_REGISTERING: u8 = 1;
/// A waker is stored in the slot and may be taken by one producer.
const WAKER_ARMED: u8 = 2;
/// One producer claimed the slot and is extracting the stored waker.
const WAKER_WAKING: u8 = 3;

/// Inline 1-byte Dekker wake slot.
pub(crate) struct WakeSlot {
  state: AtomicU8,
  slot: UnsafeCell<Option<Waker>>,
}

// SAFETY: `slot` is only reached after a state transition grants one side
// exclusive access, and `Waker` is itself `Send + Sync`.
unsafe impl Send for WakeSlot {}
// SAFETY: producers touch only `state` and the waker they exclusively claimed,
// while the consumer owns every other access under the same state protocol.
unsafe impl Sync for WakeSlot {}

impl WakeSlot {
  /// Builds a slot with no waker armed.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      state: AtomicU8::new(WAKER_EMPTY),
      slot: UnsafeCell::new(None),
    }
  }

  /// Wakes an armed consumer if present; the fast path executes only a light probe load.
  #[inline]
  pub(crate) fn notify(&self) {
    if light_probe_u8(&self.state) != WAKER_ARMED {
      return;
    }
    self.notify_slow();
  }

  /// Claims the armed waker, publishes `WAKER_EMPTY`, and wakes the consumer.
  #[cold]
  #[inline(never)]
  fn notify_slow(&self) {
    if self
      .state
      .compare_exchange(
        WAKER_ARMED,
        WAKER_WAKING,
        Ordering::Acquire,
        Ordering::Relaxed,
      )
      .is_ok()
    {
      // SAFETY: winning `WAKER_ARMED -> WAKER_WAKING` grants exclusive ownership
      // of `slot` until `WAKER_EMPTY` is published below.
      let waker = unsafe { (*self.slot.get()).take() };
      self.state.store(WAKER_EMPTY, Ordering::Release);
      if let Some(waker) = waker {
        waker.wake();
      }
    }
  }

  /// Arms or refreshes `waker` and emits [`heavy_barrier`] to close the Dekker edge.
  ///
  /// The caller must recheck its work after this call, which the barrier orders.
  pub(crate) fn register(&self, waker: &Waker) {
    loop {
      match self.state.load(Ordering::Acquire) {
        WAKER_EMPTY => {
          // SAFETY: only the single consumer accesses `slot` while `state == WAKER_EMPTY`.
          unsafe { *self.slot.get() = Some(waker.clone()) };
          self.state.store(WAKER_ARMED, Ordering::Release);
          heavy_barrier();
          return;
        }
        WAKER_ARMED => {
          if self
            .state
            .compare_exchange(
              WAKER_ARMED,
              WAKER_REGISTERING,
              Ordering::Acquire,
              Ordering::Relaxed,
            )
            .is_ok()
          {
            // SAFETY: no producer may claim `slot` while `state == WAKER_REGISTERING`.
            let same = unsafe {
              (*self.slot.get())
                .as_ref()
                .is_some_and(|old| old.will_wake(waker))
            };
            let old = if same {
              None
            } else {
              // SAFETY: exclusive access held in `WAKER_REGISTERING`.
              unsafe { (*self.slot.get()).replace(waker.clone()) }
            };
            self.state.store(WAKER_ARMED, Ordering::Release);
            heavy_barrier();
            drop(old);
            return;
          }
        }
        WAKER_WAKING | WAKER_REGISTERING => spin_loop(),
        _ => spin_loop(),
      }
    }
  }

  /// Drops any still-armed waker without waking it.
  pub(crate) fn disarm(&self) {
    loop {
      match self.state.load(Ordering::Acquire) {
        WAKER_EMPTY => return,
        WAKER_ARMED => {
          if self
            .state
            .compare_exchange(
              WAKER_ARMED,
              WAKER_REGISTERING,
              Ordering::Acquire,
              Ordering::Relaxed,
            )
            .is_ok()
          {
            // SAFETY: exclusive access held in `WAKER_REGISTERING`.
            let old = unsafe { (*self.slot.get()).take() };
            self.state.store(WAKER_EMPTY, Ordering::Release);
            drop(old);
            return;
          }
        }
        WAKER_WAKING | WAKER_REGISTERING => spin_loop(),
        _ => spin_loop(),
      }
    }
  }
}

/// Disarms a [`WakeSlot`] when its polling future resolves or is cancelled.
pub(crate) struct WakeGuard<'a> {
  slot: &'a WakeSlot,
  armed: bool,
}

impl<'a> WakeGuard<'a> {
  /// Builds a guard that arms nothing until [`Self::arm`] is called.
  #[inline]
  pub(crate) const fn new(slot: &'a WakeSlot) -> Self {
    Self { slot, armed: false }
  }

  /// Registers `waker` so the paired guard disarms it on drop.
  #[inline]
  pub(crate) fn arm(&mut self, waker: &Waker) {
    self.armed = true;
    self.slot.register(waker);
  }
}

impl Drop for WakeGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    if self.armed {
      self.slot.disarm();
    }
  }
}
