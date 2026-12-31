#![cfg(target_os = "linux")]
#![expect(
  clippy::disallowed_types,
  reason = "the wake handle is the one object shared across cores, so it needs Arc and one atomic flag"
)]

//! Cross-thread and cross-core wake handle for one Linux readiness loop.
//!
//! A wake writes one `eventfd` counter that the target loop registered on its
//! `epoll` descriptor. The shared [`WakeGate`] makes the common case nearly
//! free: a sender only reaches the kernel when the target is about to sleep,
//! and a sender that finds the loop already awake performs no syscall.

use std::{
  os::fd::{AsRawFd, OwnedFd, RawFd},
  sync::Arc,
};

use hio_linux_sys::eventfd::{drain_event_fd, new_event_fd, signal_event_fd};
use hio_queue::WakeGate;
use hio_trait::{IoResult, RemoteWake};

/// Value the loop uses to tell a wake event from ordinary completions.
pub(crate) const WAKE_UDATA: u64 = u64::MAX;

/// State shared by every clone of one wake handle.
struct WakeInner {
  /// Closed latch and awake state consulted by the sender.
  gate: WakeGate,
  /// Descriptor the owning loop polls and the sender triggers.
  fd: OwnedFd,
}

/// Handle that interrupts one Linux loop from any thread or another core.
#[derive(Clone)]
pub struct EpollWake {
  /// State shared across every clone.
  inner: Arc<WakeInner>,
}

impl EpollWake {
  /// Opens the non-blocking event counter of one loop.
  pub(crate) fn new() -> IoResult<Self> {
    let fd = new_event_fd()?;
    Ok(Self {
      inner: Arc::new(WakeInner {
        gate: WakeGate::new(),
        fd,
      }),
    })
  }

  /// Descriptor the owning loop polls.
  #[inline]
  pub(crate) fn fd(&self) -> RawFd {
    self.inner.fd.as_raw_fd()
  }

  /// Drains the counter after the loop observed its readiness.
  ///
  /// The counter is non-blocking, so a wake that raced with the read simply
  /// leaves a value behind and the level-triggered interest reports it again.
  pub(crate) fn drain(&self) {
    drain_event_fd(self.fd());
  }

  /// Marks the owning loop as gone so later wakes become no-ops.
  #[inline]
  pub(crate) fn close(&self) {
    self.inner.gate.close();
  }

  /// Marks the owning loop as running.
  #[inline]
  pub(crate) fn set_awake(&self) {
    self.inner.gate.set_awake();
  }

  /// Marks the owning loop idle and reports a racing notification.
  #[inline]
  pub(crate) fn reset_to_idle(&self) -> bool {
    self.inner.gate.reset_to_idle()
  }
}

impl RemoteWake for EpollWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    if self.inner.gate.start_wake() {
      return Ok(());
    }
    match signal_event_fd(self.fd()) {
      Ok(()) => {
        self.inner.gate.confirm_wake();
        Ok(())
      }
      Err(err) => {
        // The pending claim promised a wake that never happened, so it is
        // withdrawn: a retry has to reach the descriptor again instead of
        // waiting on `PENDING`.
        self.inner.gate.withdraw_wake();
        Err(err)
      }
    }
  }
}
