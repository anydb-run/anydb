#![cfg(target_os = "windows")]

//! Cross-thread and cross-core wake handle for one Windows loop.
//!
//! Every loop owns a private completion port. A sender wakes the loop by
//! posting one completion record whose key is [`WAKE_KEY`], so the loop picks
//! it up in the same batch harvest that drains ordinary I/O completion.
//! The shared [`WakeGate`] keeps the common case syscall-free while the
//! target loop is running: only a sender that finds the loop asleep reaches
//! the kernel.

#[cfg(feature = "test-support")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
  io,
  os::windows::io::{AsRawHandle, OwnedHandle},
  ptr,
  sync::Arc,
};

use hio_queue::WakeGate;
use hio_trait::{IoError, IoResult, RemoteWake};
use windows_sys::Win32::{Foundation::HANDLE, System::IO::PostQueuedCompletionStatus};

use crate::key::WAKE_KEY;

/// State shared by every clone of one wake handle.
///
/// `WakeInner` is `Send + Sync` automatically: the raw `HANDLE` is a
/// `*mut c_void` and therefore thread bound, but the owning wrapper
/// `std::os::windows::io::OwnedHandle` carries an explicit
/// `unsafe impl Send + Sync` in std, because a handle value may be shared and
/// transferred across a thread boundary.
struct WakeInner {
  /// Closed latch and awake state consulted by the sender.
  gate: WakeGate,
  /// Counter of actual kernel post, so a test can assert that a wake against a
  /// running loop issued zero syscall.
  #[cfg(feature = "test-support")]
  post_cnt: AtomicU64,
  /// Completion port the owning loop harvests and the sender posts to.
  iocp: OwnedHandle,
}

/// Handle that interrupts one Windows loop from any thread or another core.
#[derive(Clone)]
pub struct WinWake {
  /// State shared across every clone.
  inner: Arc<WakeInner>,
}

impl WinWake {
  /// Takes ownership of the completion port of one loop.
  pub(crate) fn new(iocp: OwnedHandle) -> Self {
    Self {
      inner: Arc::new(WakeInner {
        gate: WakeGate::new(),
        #[cfg(feature = "test-support")]
        post_cnt: AtomicU64::new(0),
        iocp,
      }),
    }
  }

  /// Raw completion port handle the owning loop harvests.
  #[inline]
  pub(crate) fn iocp_raw(&self) -> HANDLE {
    self.inner.iocp.as_raw_handle()
  }

  /// Marks the owning loop as gone so later wakes become no-op.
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

  /// Counter of actual kernel post accepted by the completion port.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn post_cnt(&self) -> u64 {
    self.inner.post_cnt.load(Ordering::Relaxed)
  }
}

impl RemoteWake for WinWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    if self.inner.gate.start_wake() {
      return Ok(());
    }
    // SAFETY: `self` holds an `Arc` to `WakeInner`, so the completion port
    // stays open for the whole call even if another clone drops concurrently;
    // `PostQueuedCompletionStatus` only enqueues a completion record with a
    // null overlapped pointer and retains neither the handle nor the pointer.
    let ok = unsafe { PostQueuedCompletionStatus(self.iocp_raw(), 0, WAKE_KEY, ptr::null()) };
    if ok != 0 {
      self.inner.gate.confirm_wake();
      #[cfg(feature = "test-support")]
      self.inner.post_cnt.fetch_add(1, Ordering::Relaxed);
      return Ok(());
    }
    let err = IoError::from(io::Error::last_os_error());
    // The loop dropped while this wake raced it, so the failure is expected.
    if self.inner.gate.is_closed() {
      return Ok(());
    }
    // The pending claim promised a wake that never happened, so it is
    // withdrawn: a retry has to reach the port again instead of waiting on
    // `PENDING`.
    self.inner.gate.withdraw_wake();
    Err(err)
  }
}
