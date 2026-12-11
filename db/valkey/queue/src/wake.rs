//! Zero-poll blocking wake router for `BLPOP`-style consumers.
//!
//! A blocked consumer parks on a one-shot channel; the writer pushes a wake
//! entry into the per-core mesh inbox of the owner core. The consumer core
//! drains the inbox and resolves exactly the matching waiter, so an idle queue
//! never burns CPU on polling. An optional remote sleep gate additionally wakes
//! the owner core when the inbox is drained by a parked loop.

use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_valkey_store::key_hash8;
use hio::{
  IoResult, RemoteWake,
  chan::oneshot::{OneshotRx, OneshotTx, channel},
};
use hio_mesh::{CoreWakeGate, MpscInbox, MpscPush};

/// One cross-core notification: key hash and the number of elements pushed.
pub type KeyWakeMsg = ([u8; 8], u32);

/// Extracts the logical key hash embedded in one physical Valkey metadata key.
///
/// A CDC event names `v{tid}{did}M{hash(k)}{k}`, so hashing the whole physical
/// key would never match the logical-key registration. The fixed `18..26` slice
/// carries the same hash the writer used when it woke its local waiters.
#[must_use]
pub fn cdc_key_hash(key: &[u8]) -> Option<[u8; 8]> {
  if key.len() < 26 || key.first() != Some(&b'v') || key.get(17) != Some(&b'M') {
    return None;
  }
  key.get(18..26)?.try_into().ok()
}

/// Portable remote wake backed by a plain function pointer.
#[derive(Clone, Copy)]
struct RemoteWakeFn(fn() -> IoResult<()>);

impl RemoteWake for RemoteWakeFn {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    (self.0)()
  }
}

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

/// Per-core inbox of cross-core key notifications.
///
/// A producer on any core calls [`KeyWakeHandle::wake`] with the changed key
/// and the number of appended elements. The owning core drains the inbox and
/// resolves the oldest local waiters of that key, so a blocked consumer on
/// another core is woken without polling.
pub struct KeyWakeInbox {
  inbox: MpscInbox<KeyWakeMsg>,
  remote: Option<CoreWakeGate<RemoteWakeFn>>,
}

impl KeyWakeInbox {
  /// Builds an empty inbox.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: MpscInbox::new(),
      remote: None,
    }
  }

  /// Attaches the remote sleep gate of the owner core.
  ///
  /// The wake function is invoked only while the owner core is parked, so a
  /// running core never pays a system call for a cross-core notification.
  #[must_use]
  pub fn with_remote(mut self, wake: fn() -> IoResult<()>) -> Self {
    self.remote = Some(CoreWakeGate::new(RemoteWakeFn(wake)));
    self
  }

  /// Creates a thread-safe producer handle for one owner core.
  #[inline]
  #[must_use]
  pub fn handle(&self) -> KeyWakeHandle<'_> {
    KeyWakeHandle {
      push: self.inbox.producer(),
      remote: self.remote.as_ref(),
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

  /// Translates one CDC key event into a local waiter wake.
  ///
  /// Only blocking list and stream readers are routed; a metadata
  /// invalidation or an unrelated consumer class is ignored.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> bool {
    let Some(key) = event.key() else {
      return false;
    };
    let hash = cdc_key_hash(key).unwrap_or_else(|| key_hash8(key));
    match event.kind {
      WatchKind::BlockingList => self.handle().wake_hash(hash, 1),
      WatchKind::StreamRead => self.handle().wake_hash(hash, usize::MAX),
      WatchKind::SysMeta | WatchKind::Generic => return false,
    }
    true
  }

  /// Translates one committed CDC key change into local waiter wakes.
  ///
  /// A put means another compute node appended to the queue, so every waiter
  /// of the physical key rechecks it; a delete changes nothing for a blocked
  /// consumer and is ignored without a spurious wake.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> bool {
    if change.value.is_none() {
      return false;
    }
    let hash = cdc_key_hash(&change.key).unwrap_or_else(|| key_hash8(&change.key));
    self.handle().wake_hash(hash, usize::MAX);
    true
  }

  /// Arms the owner core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns.
  pub fn prepare_sleep(&self, has_pending: impl FnOnce() -> bool) -> bool {
    match &self.remote {
      Some(remote) => remote.prepare_sleep(has_pending),
      None => !has_pending(),
    }
  }

  /// Restores the running state after a parked core wakes up.
  pub fn finish_sleep(&self) {
    if let Some(remote) = &self.remote {
      remote.finish_sleep();
    }
  }
}

impl Default for KeyWakeInbox {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Owned or arena-borrowed per-core key-wake inbox.
pub(crate) enum WakeSlot {
  /// Inbox owned by the engine itself.
  Owned(Box<KeyWakeInbox>),
  /// Inbox owned by a server arena that outlives the engine.
  Borrowed(&'static KeyWakeInbox),
}

impl WakeSlot {
  /// Borrows the bound inbox.
  #[inline]
  pub(crate) fn get(&self) -> &KeyWakeInbox {
    match self {
      Self::Owned(inbox) => inbox.as_ref(),
      Self::Borrowed(inbox) => inbox,
    }
  }
}

/// Thread-safe producer half of one [`KeyWakeInbox`].
pub struct KeyWakeHandle<'a> {
  push: MpscPush<'a, KeyWakeMsg>,
  remote: Option<&'a CoreWakeGate<RemoteWakeFn>>,
}

impl KeyWakeHandle<'_> {
  /// Publishes one key change and the number of appended elements.
  #[inline]
  pub fn wake(&self, key: &[u8], cnt: usize) {
    self.wake_hash(key_hash8(key), cnt);
  }

  /// Publishes one already computed logical-key hash.
  #[inline]
  pub fn wake_hash(&self, hash: [u8; 8], cnt: usize) {
    if cnt == 0 {
      return;
    }
    let cnt = u32::try_from(cnt).unwrap_or(u32::MAX);
    self.push.push((hash, cnt));
    if let Some(remote) = self.remote {
      let _ = remote.notify();
    }
  }
}

impl Clone for KeyWakeHandle<'_> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl Copy for KeyWakeHandle<'_> {}
