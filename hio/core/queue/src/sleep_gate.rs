//! Cache-padded sleep gate closing the Dekker wake edge.
//!
//! This is deliberately separate from [`crate::AwakeFlag`]. The flag a driver
//! wake handle probes is level-triggered and may race a loop that is already
//! running, so it carries an extra `AWAKE` state to skip the syscall. This gate
//! is armed only by a consumer that is about to park, so it needs no running
//! state; the producer side instead distinguishes `STATE_PENDING` (claim in
//! flight) from `STATE_SIGNALED` (wake accepted). UI loops, runtime cores
//! (`hio_exec::CoreState`) and channel selectors use this gate; only driver
//! wake handles use [`crate::AwakeFlag`].
//!
//! One gate is shared by a UI loop, a runtime core and a channel selector. The
//! consumer arms it before parking, the producer probes it after publishing
//! work and only the first producer of a frame claims the signal edge. The hot
//! probe pairs symmetrically with the arming edge: the producer uses
//! [`crate::barrier::sc_probe_usize`] and the arming edge runs
//! [`crate::barrier::sc_edge`]. On x86-64 that is one local `mfence`, and on
//! RCsc-ordered ARM64 only a compiler fence, avoiding the process-wide
//! `SYS_membarrier` cross-core IPI storm on every idle sleep.
//!
//! The claim itself is [`STATE_PENDING`], not the delivered state: a producer
//! publishes [`STATE_SIGNALED`] only after its wake syscall succeeded. A
//! producer that observes a pending edge therefore waits for that claim to
//! resolve instead of reporting a wake that may still fail, and a failed claim
//! returns the gate to [`STATE_ARMED`] so the next producer really issues the
//! wake again.

use core::{
  mem::align_of,
  ptr,
  sync::atomic::{AtomicUsize, Ordering},
};

use crate::{barrier, pad::CachePad};

/// Nobody is waiting.
pub const STATE_IDLE: u8 = 0;
/// A waiter is parked after the SC edge and expects one edge wake.
pub const STATE_ARMED: u8 = 1;
/// A producer claimed the edge and its wake syscall is still in flight.
///
/// The wake has not been delivered, so a second producer must wait for the
/// claim to resolve rather than treat this as a notification.
pub const STATE_PENDING: u8 = 2;
/// A producer dispatched the wake for the current frame and the backend
/// accepted it.
pub const STATE_SIGNALED: u8 = 3;

/// Process-local edge latch suppressing N-to-1 wakeup bursts per frame.
///
/// Each wake in flight owns a distinct stack address in this process. The
/// address is only compared, never dereferenced or shared across processes.
pub struct SleepGate(CachePad<AtomicUsize>);

// A live, aligned, nonzero address cannot collide with a public state.
const _: () = assert!(align_of::<u32>() > STATE_SIGNALED as usize);

/// Holds the marker exclusively until the final CAS, including during unwind.
struct Claim<'a> {
  word: &'a AtomicUsize,
  marker: &'a mut u32,
  next: u8,
}

impl Drop for Claim<'_> {
  #[inline]
  fn drop(&mut self) {
    // The consumer may have rearmed and another producer may already own the
    // new edge. Only the original claim may publish or roll back this wake.
    let _ = self.word.compare_exchange(
      ptr::from_mut(self.marker).addr(),
      usize::from(self.next),
      Ordering::Release,
      Ordering::Relaxed,
    );
  }
}

impl Default for SleepGate {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl SleepGate {
  /// Creates an idle gate.
  #[inline]
  pub const fn new() -> Self {
    Self(CachePad::new(AtomicUsize::new(STATE_IDLE as usize)))
  }

  /// Reads the current state with the symmetric SC probe of the Dekker pair.
  #[inline]
  pub fn state(&self) -> u8 {
    let word = barrier::sc_probe_usize(&self.0);
    if word > usize::from(STATE_SIGNALED) {
      STATE_PENDING
    } else {
      word as u8
    }
  }

  /// Publishes `STATE_ARMED` and closes the SC Dekker edge.
  #[inline]
  pub fn arm(&self) {
    self.0.store(usize::from(STATE_ARMED), Ordering::Release);
    barrier::sc_edge();
  }

  /// Calls `wake` synchronously if this producer claims the armed edge.
  ///
  /// Returns `None` without calling `wake` when the edge is unavailable. An
  /// error or panic releases this claim for retry. A consumer that starts a
  /// new frame before `wake` returns supersedes the old claim.
  #[inline]
  pub fn try_signal<E>(&self, wake: impl FnOnce() -> Result<(), E>) -> Option<Result<(), E>> {
    let mut marker = 0u32;
    if !self.claim(ptr::from_mut(&mut marker).addr()) {
      return None;
    }
    let mut claim = Claim {
      word: &self.0,
      marker: &mut marker,
      next: STATE_ARMED,
    };
    let result = wake();
    if result.is_ok() {
      claim.next = STATE_SIGNALED;
    }
    Some(result)
  }

  /// Commits an infallible handoff immediately, without a pending callback.
  #[inline]
  pub fn signal_now(&self) -> bool {
    self.claim(usize::from(STATE_SIGNALED))
  }

  #[inline]
  fn claim(&self, next: usize) -> bool {
    self
      .0
      .compare_exchange(
        usize::from(STATE_ARMED),
        next,
        Ordering::AcqRel,
        Ordering::Relaxed,
      )
      .is_ok()
  }

  /// Returns the gate to `STATE_IDLE` when the waiter starts draining.
  #[inline]
  pub fn reset_idle(&self) {
    self.0.store(usize::from(STATE_IDLE), Ordering::Release);
  }
}
