//! Cross-core key-wake mesh of one Valkey worker core.
//!
//! A producer on any core pushes one key notification into the shared inbox of
//! every sibling and signals that core's wake pump. The pump drains the inbox
//! once and dispatches each key hash to every queue with a parked consumer, so
//! a blocked `BLPOP` is reached by one task hop instead of the CDC metadata
//! feed's resolved-timestamp cadence.

use std::rc::Rc;

use anydb_kv::KvClient;
use anydb_valkey_queue::{KeyWakeHandle, KeyWakeInbox};
use hio::{
  chan::{MAsyncRx, mpmc},
  rt::PlatWake,
};

use crate::backend::{QueueHandle, ValkeyBackend};

/// Bounded scheduler signals one core-level wake pump queues between runs.
///
/// A full ring already holds a run that drains the inbox, so refusing one more
/// signal never loses a wake.
const WAKE_SIGNAL_CAP: usize = 256;

/// Producer handle of one worker core's key-wake inbox.
///
/// The handle is `Send + Copy`, so a topology launcher can move one copy to
/// every sibling core before the core starts serving.
#[derive(Clone, Copy)]
pub struct ValkeyWakePeer(KeyWakeHandle<'static>);

/// Per-core key-wake inbox, its producer handle and its pump receiver.
///
/// One mesh is built on each worker core from that core's event-loop wake
/// handle, the peers of every sibling core are filled in after the startup
/// rendezvous, and the whole mesh is then bound to the core's backend.
pub struct ValkeyWakeMesh {
  inbox: &'static KeyWakeInbox,
  peer: ValkeyWakePeer,
  pump_rx: MAsyncRx<mpmc::Ring<()>>,
  fanout: Vec<ValkeyWakePeer>,
}

impl ValkeyWakeMesh {
  /// Builds the inbox of one core from its event-loop wake handle.
  #[must_use]
  pub fn new(wake: PlatWake) -> Self {
    let (inbox, pump_rx) = KeyWakeInbox::new()
      .with_core_wake(wake)
      .with_pump_signal(WAKE_SIGNAL_CAP);
    let inbox: &'static KeyWakeInbox = Box::leak(Box::new(inbox));
    Self {
      inbox,
      peer: ValkeyWakePeer(inbox.handle()),
      pump_rx,
      fanout: Vec::new(),
    }
  }

  /// Producer handle other cores use to wake this core.
  #[inline]
  #[must_use]
  pub fn peer(&self) -> ValkeyWakePeer {
    self.peer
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
  ) -> (ValkeyBackend<B>, MAsyncRx<mpmc::Ring<()>>) {
    let fanout: Vec<KeyWakeHandle<'static>> = self.fanout.into_iter().map(|peer| peer.0).collect();
    (
      backend.with_wake_inbox(self.inbox).with_wake_fanout(fanout),
      self.pump_rx,
    )
  }
}

/// Dispatches every queued cross-core notification to every pinned queue.
///
/// The shared inbox carries only key hashes, so each message is offered to
/// every queue with a parked consumer; a queue without that hash re-parks
/// without side effects. Returns the number of key hashes drained.
pub(crate) fn pump_queue_wake<B: KvClient + 'static>(backend: &ValkeyBackend<B>) -> usize {
  let Some(inbox) = backend.wake_inbox else {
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
