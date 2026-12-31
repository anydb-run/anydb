//! Sleep gate [`CoreState`] and zero-atomic direct wake handle [`TaskWakeRef`].

use core::{
  mem::ManuallyDrop,
  ptr::{self, NonNull},
  task::Waker,
};

pub use cold_core_state::{
  CORE_NOTIFIED, CORE_PENDING, CORE_RUNNING, CORE_SLEEPING, CoreState, GatedWake,
};
use hio_trait::assert_size;

use crate::{
  task::{TaskHdr, local_inc},
  waker::{LOCAL_VTABLE, drop_local_hdr, local_waker_hdr, wake_local_hdr},
};

mod cold_core_state {
  #![expect(
    clippy::disallowed_types,
    reason = "CoreState is a single cross-core sleep-edge gate synchronized across threads"
  )]

  use alloc::sync::Arc;
  use core::hint::spin_loop;
  #[cfg(feature = "std")]
  use std::thread;

  use hio_queue::{STATE_ARMED, STATE_IDLE, STATE_PENDING, STATE_SIGNALED, SleepGate};
  use hio_trait::{CoreId, IoResult, RemoteWake};

  /// Spin iterations while waiting for another producer's wake claim to settle.
  const CLAIM_SPIN_CNT: usize = 64;

  /// Core is actively polling futures or draining completions.
  pub const CORE_RUNNING: u8 = STATE_IDLE;
  /// Core is armed on `submit_wait` sleep edge.
  pub const CORE_SLEEPING: u8 = STATE_ARMED;
  /// The backend accepted a wake for this sleep edge.
  pub const CORE_NOTIFIED: u8 = STATE_SIGNALED;
  /// A producer claimed the edge and its wake syscall is still in flight.
  ///
  /// The wake is not delivered yet, so another producer must wait for the claim
  /// to resolve instead of reporting a notification.
  pub const CORE_PENDING: u8 = STATE_PENDING;

  /// Cloneable cache-padded sleep-edge gate for one executor core.
  ///
  /// The state machine is [`hio_queue::SleepGate`], so the executor and every
  /// other hio consumer close the same Dekker edge with the same barriers
  /// instead of each spelling out its own atomic protocol.
  #[derive(Clone)]
  pub struct CoreState {
    inner: Arc<SleepGate>,
  }

  impl CoreState {
    /// Creates a core sleep gate initialized to [`CORE_RUNNING`].
    pub fn new() -> Self {
      Self {
        inner: Arc::new(SleepGate::new()),
      }
    }

    /// Reads the current core state including `CORE_PENDING` while a wake runs.
    #[inline]
    pub fn load(&self) -> u8 {
      self.inner.state()
    }

    /// Whether a clone of this gate still exists beside the owner.
    ///
    /// A sole owner has no producer that could read its sleeping state, so it
    /// may skip the sleep-edge handshake. Every producer must therefore hold a
    /// clone for as long as the owner parks; a plain shared borrow is invisible
    /// here.
    #[inline]
    pub fn is_shared(&self) -> bool {
      Arc::strong_count(&self.inner) > 1
    }

    /// Transitions the core to [`CORE_SLEEPING`] and flushes every thread's
    /// store buffer before the caller rechecks its queues.
    #[inline]
    pub fn enter_sleep(&self) {
      self.inner.arm();
    }

    /// Transitions the core back to [`CORE_RUNNING`] upon wakeup or aborted sleep.
    #[inline]
    pub fn leave_sleep(&self) {
      self.inner.reset_idle();
    }

    /// Executes `wake` on an armed edge and returns its result. A lost claim
    /// returns `None`, so the producer can recheck the current state.
    #[inline]
    pub fn try_notify(&self, wake: impl FnOnce() -> IoResult<()>) -> Option<IoResult<()>> {
      self.inner.try_signal(wake)
    }

    /// Coalesces one wake through this gate, issuing `wake` only on the sleep edge.
    ///
    /// A running or already-notified core returns `Ok(())` with zero CAS and zero
    /// syscalls; a concurrent claim in `CORE_PENDING` is awaited until it resolves.
    #[inline]
    pub fn notify(&self, mut wake: impl FnMut() -> IoResult<()>) -> IoResult<()> {
      loop {
        match self.load() {
          CORE_SLEEPING => {
            if let Some(res) = self.try_notify(&mut wake) {
              return res;
            }
          }
          CORE_PENDING => self.await_claim(),
          _ => return Ok(()),
        }
      }
    }

    #[cold]
    #[inline(never)]
    fn await_claim(&self) {
      for _ in 0..CLAIM_SPIN_CNT {
        if self.load() != CORE_PENDING {
          return;
        }
        spin_loop();
      }
      while self.load() == CORE_PENDING {
        #[cfg(feature = "std")]
        thread::yield_now();
        #[cfg(not(feature = "std"))]
        spin_loop();
      }
    }
  }

  /// Remote wake wrapper gated by a core's single [`CoreState`] (`SleepGate`).
  ///
  /// Ensures `RootWake`, remote waker tickets, blocking workers and mesh wake
  /// matrices share one sleep-edge state machine instead of stacking a second
  /// atomic gate inside the driver wake handle.
  #[derive(Clone)]
  pub struct GatedWake<W: RemoteWake> {
    state: CoreState,
    remote: W,
  }

  impl<W: RemoteWake> GatedWake<W> {
    /// Wraps `remote` behind `state`.
    #[inline]
    pub const fn new(state: CoreState, remote: W) -> Self {
      Self { state, remote }
    }

    /// Shared sleep-edge gate protecting `remote`.
    #[inline]
    pub const fn state(&self) -> &CoreState {
      &self.state
    }
  }

  impl<W: RemoteWake> RemoteWake for GatedWake<W> {
    #[inline]
    fn wake(&self) -> IoResult<()> {
      self.state.notify(|| self.remote.wake())
    }

    #[inline]
    fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
      self.state.notify(|| self.remote.wake_from_core(src_core))
    }
  }

  impl Default for CoreState {
    #[inline]
    fn default() -> Self {
      Self::new()
    }
  }
}

/// Compact 8-byte zero-atomic direct wake handle for `hio_exec` tasks (`Send + !Sync`).
///
/// Holds one owner-thread local reference (`0` atomics on creation, wake, or drop on its home
/// core) matching `LOCAL_VTABLE` `Waker` lifetime rules: off-core wake/drop returns a ticket while
/// the owner's `WakeDrainQueue` stays alive.
pub struct TaskWakeRef {
  hdr: NonNull<TaskHdr>,
}

assert_size!(TaskWakeRef, 8);

// SAFETY: moving `TaskWakeRef` across threads relies cleanly on owner vs remote `wake_local_hdr` / `drop_local_hdr`.
unsafe impl Send for TaskWakeRef {}

impl TaskWakeRef {
  /// Probes whether `waker` is a `hio_exec` owner-thread waker (`&LOCAL_VTABLE`) on its home core.
  ///
  /// When matched on the owning core, increments `local_ref` cleanly with zero atomic operations.
  #[inline]
  pub fn try_from_waker(waker: &Waker) -> Option<Self> {
    let hdr = local_waker_hdr(waker)?;
    local_inc(hdr);
    Some(Self { hdr })
  }

  /// Returns the task header this handle keeps alive.
  #[inline]
  pub fn hdr_ptr(&self) -> NonNull<TaskHdr> {
    self.hdr
  }

  /// Returns `true` if `waker` targets the identical `hio_exec` task header.
  #[inline]
  pub fn will_wake(&self, waker: &Waker) -> bool {
    ptr::eq(waker.vtable(), &raw const LOCAL_VTABLE)
      && ptr::eq(waker.data(), self.hdr.as_ptr().cast::<()>())
  }

  /// Wakes the task, consuming this reference (0-atomic L1 LIFO push on home core, remote ticket off-core).
  #[inline]
  pub fn wake(self) {
    let md = ManuallyDrop::new(self);
    wake_local_hdr(md.hdr);
  }
}

impl Drop for TaskWakeRef {
  #[inline]
  fn drop(&mut self) {
    drop_local_hdr(self.hdr);
  }
}
