//! Zero-poll blocking wake router for `BLPOP`-style consumers.
//!
//! A blocked consumer parks on a one-shot channel; the writer pushes a wake
//! entry into the per-core mesh inbox of the owner core. The consumer core
//! drains the inbox and resolves exactly the matching waiter, so an idle queue
//! never burns CPU on polling.

use hio::chan::oneshot::{OneshotRx, OneshotTx, channel};
use hio_mesh::MpscInbox;
use hio_sync::AbortToken;

/// One-shot wake handle held by a parked consumer.
pub struct Waiter {
  tx: Option<OneshotTx<()>>,
  rx: Option<OneshotRx<()>>,
}

impl Waiter {
  /// Creates a linked sender/receiver pair.
  #[must_use]
  pub fn new() -> Self {
    let (tx, rx) = channel();
    Self {
      tx: Some(tx),
      rx: Some(rx),
    }
  }

  /// Takes the receiver so the consumer can await it.
  #[inline]
  pub fn take_rx(&mut self) -> Option<OneshotRx<()>> {
    self.rx.take()
  }

  /// Resolves the waiter once; returns `false` when already notified or gone.
  pub fn notify(&mut self) -> bool {
    self.tx.take().is_some_and(|tx| tx.send(()).is_ok())
  }

  /// Whether the wake has not been delivered yet.
  #[inline]
  #[must_use]
  pub fn is_pending(&self) -> bool {
    self.tx.is_some()
  }
}

impl Default for Waiter {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Wake entry routed to the core owning one blocked consumer.
pub struct QueueWake {
  /// Hash of the queue key that produced the wake.
  pub key_hash: [u8; 8],
  /// Parked consumer handle.
  pub waiter: Waiter,
}

/// Per-core inbox of pending blocking wakes.
pub struct WakeInbox {
  inbox: MpscInbox<QueueWake>,
}

impl WakeInbox {
  /// Builds an empty inbox.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: MpscInbox::new(),
    }
  }

  /// Publishes one wake entry from any core.
  #[inline]
  pub fn push(&self, wake: QueueWake) {
    self.inbox.push(wake);
  }

  /// Drains up to `limit` wakes, stopping early once `abort` fires.
  pub fn drain(&self, limit: usize, abort: &AbortToken) -> usize {
    if abort.check().is_err() {
      return 0;
    }
    let mut cnt = 0;
    while cnt < limit {
      if self.inbox.try_pop().is_none() {
        break;
      }
      cnt += 1;
    }
    cnt
  }

  /// Whether any wake is queued or in flight.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }
}

impl Default for WakeInbox {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}
