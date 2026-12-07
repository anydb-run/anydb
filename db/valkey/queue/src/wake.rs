//! Zero-poll blocking wake router for `BLPOP`-style consumers.
//!
//! A blocked consumer parks on a one-shot channel; the writer pushes a wake
//! entry into the per-core mesh inbox of the owner core. The consumer core
//! drains the inbox and resolves exactly the matching waiter, so an idle queue
//! never burns CPU on polling.

use anydb_valkey_store::key_hash8;
use hio::chan::oneshot::{OneshotRx, OneshotTx, channel};
use hio_mesh::{MpscInbox, MpscPush};
use hio_sync::AbortToken;

/// One cross-core notification: key hash and the number of elements pushed.
pub type KeyWakeMsg = ([u8; 8], u32);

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
  ///
  /// Every drained waiter is resolved exactly once. A waiter whose receiver
  /// already closed is skipped, so a disconnected consumer never blocks a
  /// later wake.
  pub fn drain(&self, limit: usize, abort: &AbortToken) -> usize {
    if abort.check().is_err() {
      return 0;
    }
    let mut cnt = 0;
    while cnt < limit {
      if abort.check().is_err() {
        break;
      }
      let Some(mut wake) = self.inbox.try_pop() else {
        break;
      };
      let _ = wake.waiter.notify();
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

/// Per-core inbox of cross-core key notifications.
///
/// A producer on any core calls [`KeyWakeHandle::wake`] with the changed key
/// and the number of appended elements. The owning core drains the inbox and
/// resolves the oldest local waiters of that key, so a blocked consumer on
/// another core is woken without polling.
pub struct KeyWakeInbox {
  inbox: MpscInbox<KeyWakeMsg>,
}

impl KeyWakeInbox {
  /// Builds an empty inbox.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: MpscInbox::new(),
    }
  }

  /// Creates a thread-safe producer handle for one owner core.
  #[inline]
  #[must_use]
  pub fn handle(&self) -> KeyWakeHandle<'_> {
    KeyWakeHandle {
      push: self.inbox.producer(),
    }
  }

  /// Pops one pending notification.
  #[inline]
  pub(crate) fn try_pop(&self) -> Option<KeyWakeMsg> {
    self.inbox.try_pop()
  }

  /// Whether any notification is queued or in flight.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }
}

impl Default for KeyWakeInbox {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Thread-safe producer half of one [`KeyWakeInbox`].
pub struct KeyWakeHandle<'a> {
  push: MpscPush<'a, KeyWakeMsg>,
}

impl KeyWakeHandle<'_> {
  /// Publishes one key change and the number of appended elements.
  #[inline]
  pub fn wake(&self, key: &[u8], cnt: usize) {
    if cnt == 0 {
      return;
    }
    let cnt = u32::try_from(cnt).unwrap_or(u32::MAX);
    self.push.push((key_hash8(key), cnt));
  }
}

impl Clone for KeyWakeHandle<'_> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl Copy for KeyWakeHandle<'_> {}
