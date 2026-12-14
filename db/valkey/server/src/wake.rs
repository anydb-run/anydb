//! Cross-core key-wake mesh of one Valkey worker core.
//!
//! A producer on any core sends one key notification into the shared inbox of
//! every sibling; the push arms the receiver waker and the owner gate, so the
//! owner core's pump loop parked in [`WakePumpRx::recv`] is rescheduled in place
//! and drains the inbox once, dispatching each key hash to every queue with a
//! parked consumer. A blocked `BLPOP` is therefore reached by one task hop
//! instead of the CDC metadata feed's resolved-timestamp cadence, and no
//! second scheduler channel sits between a producer and the pump.
//!
//! The inbox is owned rather than anchored: the mesh, the backend and the pump
//! task share one reference-counted inbox, and every producer handle owns its
//! own sending half. The whole mesh is released when the last participant goes
//! away, so no leaked anchor and no process-lifetime borrow is involved.

use std::rc::Rc;

use anydb_kv::KvClient;
use anydb_valkey_queue::{KeyWakeHandle, KeyWakeInbox};
use hio::{IoResult, rt::PlatWake};

use crate::backend::{QueueHandle, ValkeyBackend};

/// Producer handle of one worker core's key-wake inbox.
///
/// The handle owns its sending half and the sleep gates derived from the
/// owner's executor state, so a topology launcher can move one copy to every
/// sibling core before the core starts serving without borrowing an anchor.
#[derive(Clone)]
pub struct ValkeyWakePeer(KeyWakeHandle);

/// Per-core key-wake inbox, its producer handle and its pump receiver.
///
/// One mesh is built on each worker core from that core's event-loop wake
/// handle, the peers of every sibling core are filled in after the startup
/// rendezvous, and the whole mesh is then bound to the core's backend.
pub struct ValkeyWakeMesh {
  inbox: Rc<KeyWakeInbox>,
  peer: ValkeyWakePeer,
  fanout: Vec<ValkeyWakePeer>,
}

impl ValkeyWakeMesh {
  /// Builds the inbox of one core from its event-loop wake handle.
  ///
  /// The inbox is shared with the backend and the pump task through a
  /// reference count instead of being anchored at a stable address: the
  /// cross-core producer handles are owned, so nothing has to outlive them.
  #[must_use]
  pub fn new(wake: PlatWake) -> Self {
    let inbox = Rc::new(KeyWakeInbox::new().with_core_wake(wake).with_core_pump());
    Self {
      peer: ValkeyWakePeer(inbox.handle()),
      inbox,
      fanout: Vec::new(),
    }
  }

  /// Producer handle other cores use to wake this core.
  #[inline]
  #[must_use]
  pub fn peer(&self) -> ValkeyWakePeer {
    self.peer.clone()
  }

  /// Installs the producer handles of every sibling core.
  #[must_use]
  pub fn with_peer_li(mut self, peer_li: Vec<ValkeyWakePeer>) -> Self {
    self.fanout = peer_li;
    self
  }

  /// Binds this mesh to one backend and returns its wake-pump receiver.
  pub fn into_parts<B: KvClient + 'static>(
    self,
    backend: ValkeyBackend<B>,
  ) -> (ValkeyBackend<B>, WakePumpRx) {
    let fanout: Vec<KeyWakeHandle> = self.fanout.into_iter().map(|peer| peer.0).collect();
    let backend = backend
      .with_wake_inbox(Rc::clone(&self.inbox))
      .with_wake_fanout(fanout);
    (backend, WakePumpRx { inbox: self.inbox })
  }
}

/// Wake-pump receiver of one core's key-wake inbox.
///
/// The pump loop parks in [`Self::recv`], which awaits the mesh inbox directly:
/// the inbox arms its receiver waker on every producer push and the producer
/// gate interrupts a parked event loop, so a cross-core wake reaches the pump
/// without an intermediate scheduler ring. The inbox keeps its own sending
/// half, so `recv` only returns an error when the core is already going away.
pub struct WakePumpRx {
  inbox: Rc<KeyWakeInbox>,
}

impl WakePumpRx {
  /// Awaits the next cross-core notification of this core's inbox.
  ///
  /// The await pops the notification, so it is pushed straight back: the pump
  /// loop wakes into [`pump_queue_wake`], which drains the whole inbox in the
  /// same round and offers every queued hash to every queue with a parked
  /// consumer. The tail position a re-push lands at only shifts the dispatch
  /// order, which is harmless for per-hash idempotent dispatch; dropping the
  /// popped entry instead would lose one wake per pump round.
  pub async fn recv(&self) -> IoResult<()> {
    let msg = self.inbox.recv_wake().await;
    self.inbox.push_wake(msg);
    Ok(())
  }
}

/// Dispatches every queued cross-core notification to every pinned queue.
///
/// The shared inbox carries only key hashes, so each message is offered to
/// every queue with a parked consumer; a queue without that hash re-parks
/// without side effects. Returns the number of key hashes drained.
pub(crate) fn pump_queue_wake<B: KvClient + 'static>(backend: &ValkeyBackend<B>) -> usize {
  let Some(inbox) = &backend.wake_inbox else {
    return 0;
  };
  let mut msg_li = Vec::new();
  while let Some(msg) = inbox.pop_wake() {
    msg_li.push(msg);
  }
  if msg_li.is_empty() {
    return 0;
  }
  // A queue without a parked consumer has no waiter to dispatch, so the pinned
  // blocked set is the complete dispatch target.
  let mut queue_li: Vec<QueueHandle<B>> = Vec::new();
  {
    let blocked = backend.blocked_queue_map.borrow();
    for (queue, _) in blocked.values() {
      if !queue_li.iter().any(|held| Rc::ptr_eq(held, queue)) {
        queue_li.push(Rc::clone(queue));
      }
    }
  }
  let mut drained = 0;
  for (hash, wake_cnt) in msg_li {
    let wake_cnt = usize::try_from(wake_cnt).unwrap_or(usize::MAX);
    for queue in &queue_li {
      queue.dispatch_wake(hash, wake_cnt);
    }
    drained += 1;
  }
  drained
}
