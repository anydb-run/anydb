//! Event-driven graceful-shutdown latch.
//!
//! The token combines a lock-free [`ShutdownFlag`] with a zero-buffer close
//! broadcast channel ([`mpmc::null_async`]). [`Shutdown::arm`] registers
//! `SIGINT` and `SIGTERM` through [`watch_shutdown_with`]; a delivery, or a
//! programmatic [`Shutdown::trigger`], sets the flag and closes the channel.
//! [`Shutdown::wait`] awaits that close without a timer wakeup and works
//! identically in tests that never install a signal handler.

use core::cell::RefCell;
use std::rc::Rc;

use hio::{
  chan::{CloseHandle, MAsyncRx, mpmc},
  signal::{ShutdownFlag, watch_shutdown_with},
  try_current_driver,
};

/// Shareable graceful-shutdown token.
///
/// Cloning shares one latch and one wake channel. Call [`Shutdown::arm`] on a
/// core to turn process signals into a latch hit, or [`Shutdown::trigger`] to
/// stop waiters from code.
#[derive(Clone)]
pub struct Shutdown {
  /// Latched shutdown cause.
  sig: ShutdownFlag,
  /// Per-core wake channel shared by every clone.
  inner: Rc<Inner>,
}

/// State shared by every clone of one token.
struct Inner {
  /// Close broadcast guard; taken when shutdown is triggered.
  close: RefCell<Option<CloseHandle<mpmc::Null>>>,
  /// Receiver every waiter awaits.
  rx: MAsyncRx<mpmc::Null>,
}

impl Default for Shutdown {
  fn default() -> Self {
    let (close, rx) = mpmc::null_async();
    Self {
      sig: ShutdownFlag::new(),
      inner: Rc::new(Inner {
        close: RefCell::new(Some(close)),
        rx,
      }),
    }
  }
}

impl Shutdown {
  /// Creates an idle token.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Arms `SIGINT` and `SIGTERM` on the current core.
  ///
  /// The watch task is detached, so the handler stays armed for the runtime's
  /// whole life. Returns `false` when no hio runtime is current; the operating
  /// system default then still applies.
  #[must_use = "the handler is not armed when the returned flag is false"]
  pub fn arm(&self) -> bool {
    let Some(driver) = try_current_driver() else {
      return false;
    };
    let token = self.clone();
    watch_shutdown_with(driver, move |_| token.trigger()).is_ok()
  }

  /// Whether a signal or a manual request already set the latch.
  #[inline]
  pub fn hit(&self) -> bool {
    self.sig.hit()
  }

  /// Sets the latch manually and wakes every waiter.
  ///
  /// The first cause wins, so a signal that already arrived keeps the state it
  /// recorded.
  pub fn trigger(&self) {
    self.sig.set();
    if let Some(close) = self.inner.close.borrow_mut().take() {
      close.close();
    }
  }

  /// Awaits the latch becoming hit.
  ///
  /// Must run inside an hio runtime because the close broadcast wakes through
  /// the runtime waker. A token that was already triggered returns immediately.
  pub async fn wait(&self) {
    if self.hit() {
      return;
    }
    // The channel is a close broadcast: a trigger that landed before this call
    // is observed as `Err` on the first poll, so no wakeup can be lost.
    let _ = self.inner.rx.recv().await;
  }
}
