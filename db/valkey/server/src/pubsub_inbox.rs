//! Cross-core mesh inbox and thread-safe producer handle for [`crate::server::ValkeyServer`].

use core::cell::RefCell;
use std::collections::VecDeque;

use anydb_valkey_queue::{FnWake, NoopWake};
use hio::{IoResult, rt::tuning::CoreState, r#trait::RemoteWake, yield_now};
use hio_mesh::{CoreWakeGate, InboxRx, InboxTx, inbox_channel};

use crate::pubsub_hub::MeshEvent;

/// Receive side of one worker core's mesh inbox.
///
/// The inbox stays on its owner core; a producer on any thread holds an owned
/// [`PubSubPushHandle`] built from [`Self::sender`]. The sleep gate drives the
/// executor's own [`CoreState`], so a cross-core push only issues a wake while
/// the owner core is parked; a running core reads the message through the
/// shared queue's waker instead.
pub struct PubSubInbox<W: RemoteWake = NoopWake> {
  rx: RefCell<Option<InboxRx<MeshEvent>>>,
  tx: InboxTx<MeshEvent>,
  /// Sleep-gate ingredients: the remote wake and the executor state it drives.
  remote: Option<(W, CoreState)>,
  /// Events popped during sleep recheck or pump wakeup, preserved in order.
  backlog: RefCell<VecDeque<MeshEvent>>,
}

impl PubSubInbox<NoopWake> {
  /// Builds an empty inbox that owns no cross-core sleep gate.
  #[must_use]
  pub fn new() -> Self {
    let (tx, rx) = inbox_channel();
    Self {
      rx: RefCell::new(Some(rx)),
      tx,
      remote: None,
      backlog: RefCell::new(VecDeque::new()),
    }
  }

  /// Attaches a sleep gate that drives the executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake.
  #[must_use]
  pub fn with_remote_state<F>(self, wake: F, core_state: CoreState) -> PubSubInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    PubSubInbox {
      rx: self.rx,
      tx: self.tx,
      remote: Some((FnWake::new(wake), core_state)),
      backlog: self.backlog,
    }
  }
}

impl<W: RemoteWake> PubSubInbox<W> {
  /// Whether the inbox holds a queued event.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    if !self.backlog.borrow().is_empty() {
      return true;
    }
    let Ok(mut slot) = self.rx.try_borrow_mut() else {
      return false;
    };
    let Some(rx) = slot.as_mut() else {
      return false;
    };
    if let Some(event) = rx.try_pop() {
      self.backlog.borrow_mut().push_back(event);
      return true;
    }
    false
  }

  /// Arms the owning core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns. An event that raced the arm
  /// parks in the backlog and the caller keeps running.
  pub fn prepare_sleep(&mut self) -> bool {
    match &self.remote {
      Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone())
        .prepare_sleep(|| self.has_pending()),
      None => !self.has_pending(),
    }
  }

  /// Restores the running state after a parked core wakes up.
  #[inline]
  pub fn finish_sleep(&self) {
    if let Some((wake, state)) = &self.remote {
      CoreWakeGate::new_with_state(wake.clone(), state.clone()).finish_sleep();
    }
  }

  /// Pops one queued event, including one parked during the sleep recheck.
  #[inline]
  pub fn try_pop(&self) -> Option<MeshEvent> {
    if let Some(event) = self.backlog.borrow_mut().pop_front() {
      return Some(event);
    }
    let mut slot = self.rx.try_borrow_mut().ok()?;
    slot.as_mut()?.try_pop()
  }

  /// Waits until one event is queued, so a parked loop wakes on any push.
  pub async fn recv(&self) -> Option<MeshEvent> {
    loop {
      if let Some(event) = self.backlog.borrow_mut().pop_front() {
        return Some(event);
      }
      let Some(mut lease) = PubSubRxLease::take(&self.rx) else {
        yield_now().await;
        continue;
      };
      match lease.recv().await {
        Some(event) => return Some(event),
        None => yield_now().await,
      }
    }
  }

  /// Parks the core-level mesh pump until at least one event arrives.
  pub(crate) async fn wait_ready(&self) -> IoResult<()> {
    loop {
      if !self.backlog.borrow().is_empty() {
        return Ok(());
      }
      let Some(mut lease) = PubSubRxLease::take(&self.rx) else {
        yield_now().await;
        continue;
      };
      match lease.recv().await {
        Some(event) => {
          self.backlog.borrow_mut().push_back(event);
          return Ok(());
        }
        None => yield_now().await,
      }
    }
  }

  /// Drains every queued event.
  pub(crate) fn drain(&self) -> Vec<MeshEvent> {
    let mut out_li = Vec::new();
    {
      let mut backlog = self.backlog.borrow_mut();
      while let Some(event) = backlog.pop_front() {
        out_li.push(event);
      }
    }
    if let Ok(mut slot) = self.rx.try_borrow_mut()
      && let Some(rx) = slot.as_mut()
    {
      while let Some(event) = rx.try_pop() {
        out_li.push(event);
      }
    }
    out_li
  }
}

impl<W: RemoteWake + Clone> PubSubInbox<W> {
  /// Creates a thread-safe producer handle for this inbox.
  #[inline]
  #[must_use]
  pub fn sender(&self) -> PubSubPushHandle<W> {
    PubSubPushHandle {
      tx: self.tx.clone(),
      remote: self.remote.clone(),
    }
  }
}

impl Default for PubSubInbox<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Exclusive receiver leased out of [`PubSubInbox`] while a pump task parks.
struct PubSubRxLease<'a> {
  slot: &'a RefCell<Option<InboxRx<MeshEvent>>>,
  rx: Option<InboxRx<MeshEvent>>,
}

impl<'a> PubSubRxLease<'a> {
  /// Leases the receiver, or `None` if already leased.
  #[inline]
  fn take(slot: &'a RefCell<Option<InboxRx<MeshEvent>>>) -> Option<Self> {
    let rx = slot.try_borrow_mut().ok()?.take()?;
    Some(Self { slot, rx: Some(rx) })
  }

  /// Awaits the next event from the leased receiver.
  #[inline]
  async fn recv(&mut self) -> Option<MeshEvent> {
    match self.rx.as_mut() {
      Some(rx) => rx.recv().await,
      None => None,
    }
  }
}

impl Drop for PubSubRxLease<'_> {
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take()
      && let Ok(mut slot) = self.slot.try_borrow_mut()
    {
      slot.get_or_insert(rx);
    }
  }
}

/// Thread-safe producer half of one [`PubSubInbox`].
pub struct PubSubPushHandle<W: RemoteWake = NoopWake> {
  tx: InboxTx<MeshEvent>,
  /// Sleep-gate pair of the owner core, cloned at handle time.
  remote: Option<(W, CoreState)>,
}

impl<W: RemoteWake> PubSubPushHandle<W> {
  /// Delivers one event and wakes the owner core while it is parked.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a silently dropped wake would leave a
  /// parked subscriber without the message until an unrelated event arrives.
  #[inline]
  pub fn push(&self, event: MeshEvent) -> IoResult<()> {
    let _ = self.tx.send(event);
    match &self.remote {
      Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone()).notify(),
      None => Ok(()),
    }
  }
}

impl<W: RemoteWake + Clone> Clone for PubSubPushHandle<W> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      tx: self.tx.clone(),
      remote: self.remote.clone(),
    }
  }
}
