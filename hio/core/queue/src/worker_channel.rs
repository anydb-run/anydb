//! Single-producer / single-consumer offload worker channel over [`SpscSeg`],
//! [`Doorbell`], and [`CoalescedWake`].

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::{Backoff, CoalescedWake, RawQueue, SpscSeg, park::Doorbell};

/// Bidirectional lock-free channel pairing one loop thread with one blocking worker.
pub struct SpscWorkerChannel<J, D> {
  sub: SpscSeg<J>,
  done: SpscSeg<D>,
  bell: Doorbell,
  closed: AtomicBool,
  wake_gate: CoalescedWake,
  wake_cnt: AtomicUsize,
}

impl<J, D> Default for SpscWorkerChannel<J, D> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<J, D> SpscWorkerChannel<J, D> {
  /// Creates an open channel with empty submission and completion queues.
  #[must_use]
  pub fn new() -> Self {
    Self {
      sub: SpscSeg::new(),
      done: SpscSeg::new(),
      bell: Doorbell::new(),
      closed: AtomicBool::new(false),
      wake_gate: CoalescedWake::new(),
      wake_cnt: AtomicUsize::new(0),
    }
  }

  /// Reports whether [`Self::close`] has been called.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }

  /// Marks the channel closed and wakes a parked worker.
  pub fn close(&self) {
    self.closed.store(true, Ordering::Release);
    self.bell.ring();
  }

  /// Clears the coalesced completion-wake latch prior to a drain pass.
  #[inline]
  pub fn clear_wake(&self) {
    self.wake_gate.clear();
  }

  /// Consumes the coalesced wake flag, returning `true` if a wake raced in.
  #[inline]
  pub fn take_wake(&self) -> bool {
    self.wake_gate.take()
  }

  /// Total wakeups actually emitted across [`Self::push_done`].
  #[inline]
  pub fn wake_cnt(&self) -> usize {
    self.wake_cnt.load(Ordering::Relaxed)
  }

  /// Enqueues one job from the single loop producer and rings the worker bell.
  ///
  /// # Safety
  /// Only the single producer thread may call this method concurrently.
  #[inline]
  pub unsafe fn push_sub(&self, job: J) {
    // SAFETY: caller upholds the single-producer contract of `sub`.
    unsafe { self.sub.push(job) };
    self.bell.ring();
  }

  /// Enqueues one completion from the single worker thread and coalesces a wakeup.
  ///
  /// # Safety
  /// Only the single worker thread may call this method concurrently.
  #[inline]
  pub unsafe fn push_done<E>(&self, done: D, notify_wake: impl FnOnce() -> Result<(), E>) {
    // SAFETY: caller upholds the single-producer contract of `done`.
    unsafe { self.done.push(done) };
    if self.wake_gate.notify(notify_wake) {
      self.wake_cnt.fetch_add(1, Ordering::Relaxed);
    }
  }

  /// Pops one completed outcome on the loop consumer side, if present.
  ///
  /// # Safety
  /// Only the single loop consumer thread may call this method concurrently.
  #[inline]
  pub unsafe fn try_pop_done(&self) -> Option<D> {
    // SAFETY: caller upholds the single-consumer contract of `done`.
    unsafe { self.done.try_pop() }
  }

  /// Receives the next submission on the worker side, spinning briefly after
  /// work before parking on [`Doorbell`] until a job arrives or the channel closes.
  ///
  /// # Safety
  /// Only the single worker consumer thread may call this method concurrently.
  pub unsafe fn recv_sub(&self, worked: bool) -> Option<J> {
    if worked {
      let mut backoff = Backoff::new();
      loop {
        if self.is_closed() {
          return None;
        }
        // SAFETY: caller upholds the single-consumer contract of `sub`.
        if let Some(job) = unsafe { self.sub.try_pop() } {
          return Some(job);
        }
        if backoff.is_done() {
          break;
        }
        backoff.snooze();
      }
    }
    loop {
      if self.is_closed() {
        return None;
      }
      // SAFETY: caller upholds the single-consumer contract of `sub`.
      if let Some(job) = unsafe { self.sub.try_pop() } {
        return Some(job);
      }
      self.bell.arm();
      // SAFETY: caller upholds the single-consumer contract of `sub`.
      if let Some(job) = unsafe { self.sub.try_pop() } {
        self.bell.disarm();
        return Some(job);
      }
      if self.is_closed() {
        self.bell.disarm();
        return None;
      }
      self.bell.wait_if_armed();
      self.bell.disarm();
    }
  }
}
