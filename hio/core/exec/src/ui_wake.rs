//! Edge-coalesced host UI wake bridge for non-blocking event-loop integration.
//!
//! When background threads or off-core workers enqueue work onto an executor
//! embedded inside a desktop UI loop (`NSRunLoop`, `CFRunLoop`, Wayland, Win32),
//! calling the host wake primitive on every wake wastes syscalls. [`UiWakeBridge`]
//! coalesces bursts into a single edge-triggered [`UiWakeAdapter::wake_ui`] call
//! until [`Executor::poll_step`](crate::Executor::poll_step) re-arms the latch at
//! the start of the next frame/turn.

use hio_trait::{CoreId, IoResult, RemoteWake, UiWakeAdapter};

/// Isolated atomic wake-coalescing state shared across threads.
mod cold_ui {
  #![expect(
    clippy::disallowed_types,
    reason = "UiWakeBridge coalesces cross-thread wakeups to the host UI event loop"
  )]

  use alloc::sync::Arc;

  use hio_queue::{STATE_SIGNALED, SleepGate};
  use hio_trait::{IoResult, RemoteWake, UiWakeAdapter};

  struct UiWakeInner<A: UiWakeAdapter> {
    adapter: A,
    /// Edge latch: `ARMED` waits for the next edge, `SIGNALED` marks one
    /// already delivered to the host loop.
    gate: Arc<SleepGate>,
  }

  /// Concrete type-erased disarm handle stored in [`crate::Executor`] without `dyn`.
  #[derive(Clone)]
  pub(crate) struct UiDisarmFlag {
    gate: Arc<SleepGate>,
  }

  impl UiDisarmFlag {
    /// Re-arms the edge latch before draining ready queues in
    /// [`crate::Executor::poll_step`].
    ///
    /// Arming publishes the reset with the heavy half of the Dekker pair, so the
    /// drain that follows either observes the work pushed before the producer's
    /// signal, or the producer observes the armed latch and issues the host wake
    /// itself.
    #[inline]
    pub(crate) fn rearm_latch(&self) {
      self.gate.arm();
    }
  }

  /// Edge-coalescing wrapper implementing [`RemoteWake`] over a platform [`UiWakeAdapter`].
  pub struct UiWakeBridge<A: UiWakeAdapter> {
    inner: Arc<UiWakeInner<A>>,
  }

  impl<A: UiWakeAdapter> Clone for UiWakeBridge<A> {
    #[inline]
    fn clone(&self) -> Self {
      Self {
        inner: Arc::clone(&self.inner),
      }
    }
  }

  impl<A: UiWakeAdapter> UiWakeBridge<A> {
    /// Wraps `adapter` with an armed, unsignalled edge latch.
    pub fn new(adapter: A) -> Self {
      let gate = Arc::new(SleepGate::new());
      // `ARMED` is the "waiting for a wake edge" state, so the first producer
      // claims it and every later one coalesces into the same host wake.
      gate.arm();
      Self {
        inner: Arc::new(UiWakeInner { adapter, gate }),
      }
    }

    /// Returns a concrete handle used by [`crate::Executor::poll_step`] to reset the latch.
    #[inline]
    pub(crate) fn disarm_flag(&self) -> UiDisarmFlag {
      UiDisarmFlag {
        gate: Arc::clone(&self.inner.gate),
      }
    }

    /// Borrows the underlying host UI adapter.
    #[inline]
    pub fn adapter(&self) -> &A {
      &self.inner.adapter
    }

    /// Returns whether a wake edge is currently latched pending UI servicing.
    #[inline]
    pub fn is_armed(&self) -> bool {
      self.inner.gate.state() == STATE_SIGNALED
    }

    /// Re-arms the latch before draining ready queues in `Executor::poll_step`.
    #[inline]
    pub fn rearm_latch(&self) {
      self.inner.gate.arm();
    }
  }

  impl<A: UiWakeAdapter> RemoteWake for UiWakeBridge<A> {
    #[inline]
    fn wake(&self) -> IoResult<()> {
      self
        .inner
        .gate
        .try_signal(|| {
          self.inner.adapter.wake_ui();
          Ok(())
        })
        .transpose()
        .map(drop)
    }
  }
}

pub(crate) use cold_ui::UiDisarmFlag;
pub use cold_ui::UiWakeBridge;

/// Internal remote wake handle forwarding to both the I/O driver and UI adapter bridge.
pub(crate) struct CompositeWake<W: RemoteWake, A: UiWakeAdapter> {
  pub(crate) driver: W,
  pub(crate) ui: UiWakeBridge<A>,
}

impl<W: RemoteWake, A: UiWakeAdapter> Clone for CompositeWake<W, A> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      driver: self.driver.clone(),
      ui: self.ui.clone(),
    }
  }
}

impl<W: RemoteWake, A: UiWakeAdapter> RemoteWake for CompositeWake<W, A> {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    let drv_res = self.driver.wake();
    let _ = self.ui.wake();
    drv_res
  }

  #[inline]
  fn wake_from_core(&self, src_core: CoreId) -> IoResult<()> {
    let drv_res = self.driver.wake_from_core(src_core);
    let _ = self.ui.wake();
    drv_res
  }
}
