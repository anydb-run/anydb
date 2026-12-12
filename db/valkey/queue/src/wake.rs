//! Zero-poll blocking wake router for `BLPOP`-style consumers.
//!
//! A blocked consumer parks on a one-shot channel; the writer pushes a wake
//! entry into the per-core mesh inbox of the owner core. The consumer core
//! drains the inbox and resolves exactly the matching waiter, so an idle queue
//! never burns CPU on polling. A static remote-wake type drives the optional
//! sleep gate that wakes the owner core when the inbox is drained by a parked
//! loop.

use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_valkey_store::parse_meta_key;
use hio::{
  IoError, IoResult,
  chan::{
    MAsyncRx, MAsyncTx, TrySendErr, mpmc,
    oneshot::{OneshotRx, OneshotTx, channel},
  },
  rt::{PlatWake, tuning::CoreState},
  r#trait::RemoteWake,
};
use hio_mesh::{CoreWakeGate, MpscInbox, MpscPush};

/// One cross-core notification: key hash and the number of elements pushed.
pub type KeyWakeMsg = ([u8; 8], u32);

/// Remote-wake body that does nothing.
///
/// An owned inbox without a sleep gate has no cross-core producer to wake, so
/// the local core consumes its own notifications directly.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopWake;

impl RemoteWake for NoopWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Portable remote wake backed by one static callable.
///
/// The callable is a generic type parameter instead of a bare function pointer,
/// so the compiler monomorphizes the wake and a closure can carry captured
/// state without erasing it behind a vtable.
#[derive(Debug, Clone, Copy)]
pub struct FnWake<F>(F);

impl<F> FnWake<F> {
  /// Wraps one callable wake body.
  #[inline]
  pub const fn new(wake: F) -> Self {
    Self(wake)
  }
}

impl<F> RemoteWake for FnWake<F>
where
  F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
{
  #[inline]
  fn wake(&self) -> IoResult<()> {
    (self.0)()
  }
}

/// Extracts the logical key hash embedded in one physical Valkey metadata key.
///
/// A CDC event names `v{tid}{did}M{hash(k)}{k}`, so hashing the whole physical
/// key would never match the logical-key registration. The exported physical
/// key parser decodes the fixed head instead of repeating its byte offsets.
#[must_use]
pub fn cdc_key_hash(key: &[u8]) -> Option<[u8; 8]> {
  parse_meta_key(key).map(|view| view.hash)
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
pub struct KeyWakeInbox<W: RemoteWake = NoopWake> {
  inbox: MpscInbox<KeyWakeMsg>,
  remote: Option<CoreWakeGate<W>>,
  /// Sleep gate that drives the real worker executor of this core.
  ///
  /// A producer on another core notifies this gate, so the owner event loop is
  /// woken from its park instead of waiting for a CDC batch. The gate shares
  /// one [`CoreState`] with the blocking consumer's park step, so a producer
  /// never issues a wake syscall for a core that is still running.
  core_remote: Option<CoreWakeGate<PlatWake>>,
  /// Scheduler signal of the owner core's wake pump.
  ///
  /// Pushing into the inbox alone never wakes the owner executor: the pump task
  /// is the only reader that can dispatch the message to every queue of the
  /// core. This channel schedules that task, so a cross-core wake is a task hop
  /// instead of a CDC round trip.
  signal: Option<&'static MAsyncTx<mpmc::Ring<()>>>,
}

impl KeyWakeInbox<NoopWake> {
  /// Builds an empty inbox that owns no cross-core sleep gate.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: MpscInbox::new(),
      remote: None,
      core_remote: None,
      signal: None,
    }
  }

  /// Attaches the remote sleep gate of the owner core.
  ///
  /// The wake callable is invoked only while the owner core is parked, so a
  /// running core never pays a system call for a cross-core notification.
  #[must_use]
  pub fn with_remote<F>(self, wake: F) -> KeyWakeInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    self.with_remote_state(wake, CoreState::new())
  }

  /// Attaches a sleep gate that drives an existing executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake.
  #[must_use]
  pub fn with_remote_state<F>(self, wake: F, core_state: CoreState) -> KeyWakeInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    KeyWakeInbox {
      inbox: self.inbox,
      remote: Some(CoreWakeGate::new_with_state(FnWake::new(wake), core_state)),
      core_remote: None,
      signal: None,
    }
  }
}

impl<W: RemoteWake> KeyWakeInbox<W> {
  /// Attaches the real event-loop wake handle of the owning worker core.
  ///
  /// A producer notifies this gate in addition to scheduling the pump signal,
  /// so a park loop on the owner core shares one sleep edge with it. The
  /// `PlatWake` comes from the core's hio driver.
  #[must_use]
  pub fn with_core_wake(self, wake: PlatWake) -> Self {
    Self {
      inbox: self.inbox,
      remote: self.remote,
      core_remote: Some(CoreWakeGate::new(wake)),
      signal: None,
    }
  }

  /// Builds the bounded scheduler signal of this inbox's wake pump.
  ///
  /// Returns the receiver that the owner core's pump task awaits. The sender is
  /// leaked because every producer handle of this inbox keeps a `'static`
  /// reference, exactly like the inbox itself. The capacity bounds the number
  /// of queued scheduler signals; a full ring already has a wake in flight, so
  /// a refused signal never loses one.
  #[must_use]
  pub fn with_pump_signal(self, cap: usize) -> (Self, MAsyncRx<mpmc::Ring<()>>) {
    let (tx, rx) = mpmc::bounded_async::<()>(cap);
    let signal: &'static MAsyncTx<mpmc::Ring<()>> = Box::leak(Box::new(tx));
    (
      Self {
        inbox: self.inbox,
        remote: self.remote,
        core_remote: self.core_remote,
        signal: Some(signal),
      },
      rx,
    )
  }

  /// Whether this inbox schedules a pump task on the owner core.
  #[inline]
  #[must_use]
  pub fn has_pump_signal(&self) -> bool {
    self.signal.is_some()
  }

  /// Attaches the real event-loop wake handle over an explicit executor state.
  ///
  /// A caller that can obtain `executor.core_state()` passes it here so the
  /// producer side and the executor park loop share one three-state machine.
  #[must_use]
  pub fn with_core_wake_state(self, wake: PlatWake, core_state: CoreState) -> Self {
    Self {
      inbox: self.inbox,
      remote: self.remote,
      core_remote: Some(CoreWakeGate::new_with_state(wake, core_state)),
      signal: None,
    }
  }
}

impl<W: RemoteWake> KeyWakeInbox<W> {
  /// Creates a thread-safe producer handle for one owner core.
  #[inline]
  #[must_use]
  pub fn handle(&self) -> KeyWakeHandle<'_, W> {
    KeyWakeHandle {
      push: self.inbox.producer(),
      remote: self.remote.as_ref(),
      core_remote: self.core_remote.as_ref(),
      signal: self.signal,
    }
  }

  /// Pops one pending notification.
  #[inline]
  pub(crate) fn try_pop(&self) -> Option<KeyWakeMsg> {
    self.inbox.try_pop()
  }

  /// Pops one pending notification for a core-level wake pump.
  ///
  /// A shared inbox is drained by the owner core's pump task, which dispatches
  /// each message to every queue of that core; the queue crate cannot know the
  /// other queues, so the pop is exposed.
  #[inline]
  pub fn pop_wake(&self) -> Option<KeyWakeMsg> {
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
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of reporting the event as
  /// unhandled and losing the wake silently.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> IoResult<bool> {
    let Some(key) = event.key() else {
      return Ok(false);
    };
    // A watch event may already name a logical key (a local foreground write),
    // while a CDC change always names the physical metadata row.
    let hash = cdc_key_hash(key).unwrap_or_else(|| anydb_valkey_store::key_hash8(key));
    match event.kind {
      WatchKind::BlockingList => self.handle().wake_hash(hash, 1).map(|()| true),
      WatchKind::StreamRead => self.handle().wake_hash(hash, usize::MAX).map(|()| true),
      WatchKind::SysMeta | WatchKind::Generic => Ok(false),
    }
  }

  /// Translates one committed CDC key change into local waiter wakes.
  ///
  /// A put means another compute node appended to the queue, so every waiter
  /// of the physical key rechecks it; a delete changes nothing for a blocked
  /// consumer and is ignored without a spurious wake.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> IoResult<bool> {
    if change.value.is_none() {
      return Ok(false);
    }
    let Some(hash) = cdc_key_hash(&change.key) else {
      return Ok(false);
    };
    self.handle().wake_hash(hash, usize::MAX).map(|()| true)
  }

  /// Arms the owner core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns.
  pub fn prepare_sleep(&self, has_pending: impl FnOnce() -> bool) -> bool {
    if let Some(remote) = &self.core_remote {
      return remote.prepare_sleep(has_pending);
    }
    match &self.remote {
      Some(remote) => remote.prepare_sleep(has_pending),
      None => !has_pending(),
    }
  }

  /// Restores the running state after a parked core wakes up.
  pub fn finish_sleep(&self) {
    if let Some(remote) = &self.core_remote {
      remote.finish_sleep();
    }
    if let Some(remote) = &self.remote {
      remote.finish_sleep();
    }
  }
}

impl Default for KeyWakeInbox<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Owned or arena-borrowed per-core key-wake inbox.
pub(crate) enum WakeSlot<W: RemoteWake = NoopWake> {
  /// Inbox owned by the engine itself.
  Owned(Box<KeyWakeInbox<W>>),
  /// Inbox owned by a server arena that outlives the engine.
  Borrowed(&'static KeyWakeInbox<W>),
}

impl<W: RemoteWake> WakeSlot<W> {
  /// Borrows the bound inbox.
  #[inline]
  pub(crate) fn get(&self) -> &KeyWakeInbox<W> {
    match self {
      Self::Owned(inbox) => inbox.as_ref(),
      Self::Borrowed(inbox) => inbox,
    }
  }
}

/// Thread-safe producer half of one [`KeyWakeInbox`].
pub struct KeyWakeHandle<'a, W: RemoteWake = NoopWake> {
  push: MpscPush<'a, KeyWakeMsg>,
  remote: Option<&'a CoreWakeGate<W>>,
  core_remote: Option<&'a CoreWakeGate<PlatWake>>,
  signal: Option<&'static MAsyncTx<mpmc::Ring<()>>>,
}

impl<W: RemoteWake> KeyWakeHandle<'_, W> {
  /// Publishes one key change and the number of appended elements.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of silently dropping it.
  #[inline]
  pub fn wake(&self, key: &[u8], cnt: usize) -> IoResult<()> {
    self.wake_hash(anydb_valkey_store::key_hash8(key), cnt)
  }

  /// Publishes one already computed logical-key hash.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a core that cannot be woken would leave
  /// its blocked consumer parked forever.
  #[inline]
  pub fn wake_hash(&self, hash: [u8; 8], cnt: usize) -> IoResult<()> {
    if cnt == 0 {
      return Ok(());
    }
    let cnt = u32::try_from(cnt).unwrap_or(u32::MAX);
    self.push.push((hash, cnt));
    if let Some(signal) = self.signal {
      match signal.try_send(()) {
        Ok(()) | Err(TrySendErr::Full(())) => {}
        Err(TrySendErr::Closed(())) => return Err(IoError::closed()),
      }
    }
    if let Some(remote) = self.core_remote {
      return remote.notify();
    }
    match self.remote {
      Some(remote) => remote.notify(),
      None => Ok(()),
    }
  }
}

impl<W: RemoteWake> Clone for KeyWakeHandle<'_, W> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<W: RemoteWake> Copy for KeyWakeHandle<'_, W> {}
