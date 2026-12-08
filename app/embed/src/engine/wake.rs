//! Local release wakeup for blocking advisory-lock acquisitions.
//!
//! The durable lease is the cross-node authority; this seam only translates a
//! local `unlock` (or a CDC invalidation) into a zero-poll wake. Waiters queue
//! on a single `Notify` and compare a generation counter, so a release that
//! races registration is never lost.

use core::cell::Cell;

use anydb_catalog::LockWake;
use hio_sync::Notify;

/// Per-process advisory release signal.
pub(crate) struct LocalLockWake {
  notify: Notify,
  generation: Cell<u64>,
}

impl Default for LocalLockWake {
  fn default() -> Self {
    Self {
      notify: Notify::new(),
      generation: Cell::new(0),
    }
  }
}

impl LocalLockWake {
  /// Builds one idle wake handle.
  #[inline]
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Wakes every waiter queued before this call.
  ///
  /// The generation bump happens before the broadcast, so a waiter that
  /// registers between the two observes the new generation and returns without
  /// parking.
  pub(crate) fn signal(&self) {
    self.generation.set(self.generation.get().saturating_add(1));
    self.notify.notify_waiter_li();
  }
}

impl LockWake for LocalLockWake {
  async fn wait_for_change(&self) -> bool {
    let observed = self.generation.get();
    loop {
      let notified = self.notify.notified();
      if self.generation.get() != observed {
        return true;
      }
      notified.await;
      if self.generation.get() != observed {
        return true;
      }
    }
  }
}
