//! Per-core pub/sub fan-out and cross-core delivery through the shared mesh.
//!
//! Subscribers are indexed by tenant, exact channel, glob pattern and shard
//! channel. A local publish walks the matching indexes of the publisher tenant
//! and pushes a typed message into every subscriber outbox; it also notifies the
//! session wake signal so a parked active loop flushes the frame at once. A
//! publish that has to reach another worker core is copied into that core's
//! [`anydb_net::CoreInbox`] and wakes the receiving core through its executor
//! sleep gate; the owner drains it on its next boundary and resolves the local
//! subscribers, so no lock or atomic sits on the hot path. A CDC [`WatchEvent`]
//! reuses the shard channel as its invalidation transport and also bumps the
//! snapshot stamp of every watched key.
//!
//! The same inbox carries [`MeshEvent::Repl`] summaries: every replica
//! acknowledgement broadcasts the sending core's per-scope progress, so a
//! `WAIT` issued on any core counts every replica of the node.

use std::{cell::RefCell, rc::Rc};

use anydb_base::{TenantId, glob_match};
use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_kv::KvClient;
use anydb_net::CoreInbox;
use anydb_valkey_queue::{FnWake, NoopWake};
use hio::{IoResult, rt::tuning::CoreState, select, r#trait::RemoteWake};
use hio_buf::LocalBufMut;
use hio_mesh::{CoreWakeGate, InboxTx};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use crate::{
  cdc_handle::ValkeyCdcHandle,
  error::Result,
  pubsub::{PubSubPush, PubSubSub, SubKind},
  server::ValkeyServer,
  session::ValkeySession,
};

/// One published message crossing a core boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeshPub {
  /// Tenant owning both the publisher and the subscribers.
  pub tenant_id: TenantId,
  /// Whether the channel is a shard channel.
  pub is_shard: bool,
  /// Published channel or shard channel.
  pub channel: Vec<u8>,
  /// Message payload.
  pub payload: Vec<u8>,
}

/// Node replication progress summary of one sending core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplProg {
  /// Exported scope, as `(tenant, database)` wire identifiers.
  pub scope: (u64, u64),
  /// Worker core index of the sender.
  pub from_core: u32,
  /// Acknowledged offset of every replica attached to the sender's stream.
  ///
  /// Carrying each attachment's own offset keeps a `WAIT` that asks for a
  /// mid-stream offset from projecting the stream maximum onto replicas that
  /// have not reached it yet.
  pub ack_offset_li: Vec<u64>,
  /// Projection watermark the sender's stream reached.
  pub resolved_ts: u64,
}

/// One event carried by a worker core's mesh inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshEvent {
  /// A published pub/sub message.
  Pub(MeshPub),
  /// A node replication progress summary.
  Repl(ReplProg),
}

impl From<MeshPub> for MeshEvent {
  #[inline]
  fn from(pub_msg: MeshPub) -> Self {
    Self::Pub(pub_msg)
  }
}

/// Receive side of one worker core's mesh inbox.
///
/// The inbox stays on its owner core; a producer on any thread holds an owned
/// [`PubSubPushHandle`] built from [`Self::sender`]. The sleep gate drives the
/// executor's own [`CoreState`], so a cross-core push only issues a wake while
/// the owner core is parked; a running core reads the message through the
/// shared queue's waker instead. The local wake signal lives on the owning
/// server, so the inbox itself carries no shared notification state.
pub struct PubSubInbox<W: RemoteWake = NoopWake> {
  inbox: CoreInbox<MeshEvent>,
  /// Sleep-gate ingredients: the remote wake and the executor state it drives.
  remote: Option<(W, CoreState)>,
  /// Event popped during the sleep-edge recheck, kept for the next read.
  backlog: Option<MeshEvent>,
}

impl PubSubInbox<NoopWake> {
  /// Builds an empty inbox that owns no cross-core sleep gate.
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: CoreInbox::new(),
      remote: None,
      backlog: None,
    }
  }

  /// Attaches a sleep gate that drives the executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake. The isolated `CoreState::new()` form is gone: every caller passes
  /// the state its executor actually parks on.
  #[must_use]
  pub fn with_remote_state<F>(self, wake: F, core_state: CoreState) -> PubSubInbox<FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    PubSubInbox {
      inbox: self.inbox,
      remote: Some((FnWake::new(wake), core_state)),
      backlog: self.backlog,
    }
  }
}

impl<W: RemoteWake> PubSubInbox<W> {
  /// Whether the inbox holds a queued event.
  #[inline]
  #[must_use]
  pub fn has_pending(&mut self) -> bool {
    if self.backlog.is_none() {
      self.backlog = self.inbox.try_pop();
    }
    self.backlog.is_some()
  }

  /// Arms the owning core for sleep and rechecks the inbox under a full barrier.
  ///
  /// Returns `true` when the core may park; the caller must then call
  /// [`Self::finish_sleep`] after the park returns. An event that raced the arm
  /// parks in the backlog and the caller keeps running.
  pub fn prepare_sleep(&mut self) -> bool {
    match &self.remote {
      Some((wake, state)) => {
        // A temporary gate shares the executor state, so the sleep edge stays
        // the one the executor parks on.
        CoreWakeGate::new_with_state(wake.clone(), state.clone())
          .prepare_sleep(|| self.has_pending())
      }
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
  pub fn try_pop(&mut self) -> Option<MeshEvent> {
    if let Some(event) = self.backlog.take() {
      return Some(event);
    }
    self.inbox.try_pop()
  }

  /// Waits until one event is queued, so a parked loop wakes on any push.
  ///
  /// A remote-core publish signals the executor gate only while the core is
  /// parked; a running core picks the event through the shared queue's own
  /// waker, which is what keeps a parked subscribed session responsive without
  /// any polling.
  #[inline]
  pub async fn recv(&mut self) -> Option<MeshEvent> {
    self.inbox.recv().await
  }

  /// Drains every queued event.
  fn drain(&mut self) -> Vec<MeshEvent> {
    let mut out_li = Vec::new();
    if let Some(event) = self.backlog.take() {
      out_li.push(event);
    }
    while let Some(event) = self.inbox.try_pop() {
      out_li.push(event);
    }
    out_li
  }
}

impl<W: RemoteWake + Clone> PubSubInbox<W> {
  /// Creates a thread-safe producer handle for this inbox.
  ///
  /// The handle owns its queue sender plus a clone of the sleep-gate pair, so
  /// any pinned worker thread can push through it without the inbox staying
  /// borrowed and without leaking the inbox itself.
  #[inline]
  #[must_use]
  pub fn sender(&self) -> PubSubPushHandle<W> {
    PubSubPushHandle {
      tx: self.inbox.sender(),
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
    // A closed receiver drops the event; the owner core is gone, so nothing
    // can consume it.
    let _ = self.tx.send(event);
    match &self.remote {
      Some((wake, state)) => CoreWakeGate::new_with_state(wake.clone(), state.clone()).notify(),
      None => Ok(()),
    }
  }
}

/// Subscription indexes of one tenant.
#[derive(Default)]
struct SubIndex {
  /// Exact channel subscriptions.
  exact: HashMap<Vec<u8>, Vec<PubSubSub>>,
  /// Glob pattern subscriptions.
  pattern: HashMap<Vec<u8>, Vec<PubSubSub>>,
  /// Shard channel subscriptions.
  shard: HashMap<Vec<u8>, Vec<PubSubSub>>,
}

impl SubIndex {
  /// Whether the tenant holds no subscription of any class.
  fn is_empty(&self) -> bool {
    self.exact.is_empty() && self.pattern.is_empty() && self.shard.is_empty()
  }
}

/// Subscription registry of one worker core.
pub(crate) struct PubSubHub {
  tenant: HashMap<TenantId, SubIndex>,
}

impl PubSubHub {
  /// Builds an empty hub with no mesh peers.
  #[must_use]
  pub fn new() -> Self {
    Self {
      tenant: HashMap::new(),
    }
  }

  /// Registers one subscription under `tenant_id`.
  pub(crate) fn subscribe(
    &mut self,
    kind: SubKind,
    tenant_id: TenantId,
    name: &[u8],
    sub: PubSubSub,
  ) {
    let map = self.map_mut(tenant_id, kind);
    let sub_li = map.entry(name.to_vec()).or_default();
    if sub_li.iter().any(|held| held.client_id == sub.client_id) {
      return;
    }
    sub_li.push(sub);
  }

  /// Removes one subscription of `tenant_id`.
  pub(crate) fn unsubscribe(
    &mut self,
    kind: SubKind,
    tenant_id: TenantId,
    client_id: u64,
    name: &[u8],
  ) {
    let map = self.map_mut(tenant_id, kind);
    if let Some(sub_li) = map.get_mut(name) {
      sub_li.retain(|sub| sub.client_id != client_id);
      if sub_li.is_empty() {
        map.remove(name);
      }
    }
    self.prune(tenant_id);
  }

  /// Removes every subscription of one client inside one tenant.
  pub(crate) fn remove_client(&mut self, tenant_id: TenantId, client_id: u64) {
    if let Some(index) = self.tenant.get_mut(&tenant_id) {
      for map in [&mut index.exact, &mut index.pattern, &mut index.shard] {
        map.retain(|_, sub_li| {
          sub_li.retain(|sub| sub.client_id != client_id);
          !sub_li.is_empty()
        });
      }
    }
    self.prune(tenant_id);
  }

  /// Resolves the local subscribers of one published message.
  pub(crate) fn deliver_local(
    &mut self,
    tenant_id: TenantId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> usize {
    let Some(index) = self.tenant.get_mut(&tenant_id) else {
      return 0;
    };
    if is_shard {
      return deliver(&index.shard, channel, |sub| {
        sub.outbox.borrow_mut().push(PubSubPush::Shard {
          channel: channel.to_vec(),
          payload: payload.to_vec(),
        });
        sub.wake.notify_one();
      });
    }
    let mut cnt = deliver(&index.exact, channel, |sub| {
      sub.outbox.borrow_mut().push(PubSubPush::Message {
        channel: channel.to_vec(),
        payload: payload.to_vec(),
      });
      sub.wake.notify_one();
    });
    for (pattern, sub_li) in &index.pattern {
      if !glob_match(pattern, channel) {
        continue;
      }
      for sub in sub_li {
        sub.outbox.borrow_mut().push(PubSubPush::Pattern {
          pattern: pattern.clone(),
          channel: channel.to_vec(),
          payload: payload.to_vec(),
        });
        sub.wake.notify_one();
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Exact channels of one tenant with at least one subscriber.
  pub(crate) fn channel_li(&self, tenant_id: TenantId, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
    self
      .tenant
      .get(&tenant_id)
      .map_or_else(Vec::new, |index| matching_name_li(&index.exact, pattern))
  }

  /// Shard channels of one tenant with at least one subscriber.
  pub(crate) fn shard_channel_li(
    &self,
    tenant_id: TenantId,
    pattern: Option<&[u8]>,
  ) -> Vec<Vec<u8>> {
    self
      .tenant
      .get(&tenant_id)
      .map_or_else(Vec::new, |index| matching_name_li(&index.shard, pattern))
  }

  /// Subscribers of one exact channel inside one tenant.
  pub(crate) fn channel_sub_cnt(&self, tenant_id: TenantId, channel: &[u8]) -> usize {
    self
      .tenant
      .get(&tenant_id)
      .and_then(|index| index.exact.get(channel))
      .map_or(0, Vec::len)
  }

  /// Subscribers of one shard channel inside one tenant.
  pub(crate) fn shard_sub_cnt(&self, tenant_id: TenantId, channel: &[u8]) -> usize {
    self
      .tenant
      .get(&tenant_id)
      .and_then(|index| index.shard.get(channel))
      .map_or(0, Vec::len)
  }

  /// Number of distinct subscribed patterns of one tenant.
  pub(crate) fn pattern_cnt(&self, tenant_id: TenantId) -> usize {
    self
      .tenant
      .get(&tenant_id)
      .map_or(0, |index| index.pattern.len())
  }

  /// Mutable index of one subscription class inside one tenant.
  fn map_mut(
    &mut self,
    tenant_id: TenantId,
    kind: SubKind,
  ) -> &mut HashMap<Vec<u8>, Vec<PubSubSub>> {
    let index = self.tenant.entry(tenant_id).or_default();
    match kind {
      SubKind::Chan => &mut index.exact,
      SubKind::Pattern => &mut index.pattern,
      SubKind::Shard => &mut index.shard,
    }
  }

  /// Drops the tenant index once it holds no subscription.
  fn prune(&mut self, tenant_id: TenantId) {
    if self.tenant.get(&tenant_id).is_some_and(SubIndex::is_empty) {
      self.tenant.remove(&tenant_id);
    }
  }
}

impl Default for PubSubHub {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Mesh fan-out targets of one worker core.
///
/// The subscriber registry is wake-agnostic, so the typed peer handles live
/// here: a same-thread sibling listener is an inbox plus its local wake signal,
/// while a remote thread is a thread-safe producer handle.
/// One same-thread peer inbox and the local wake signal of its owner.
type PeerSlot<W> = (Rc<RefCell<PubSubInbox<W>>>, Rc<Notify>);

pub(crate) struct MeshFanout<W: RemoteWake = NoopWake> {
  peer_li: Vec<PeerSlot<W>>,
  remote_peer_li: Vec<PubSubPushHandle<W>>,
}

impl<W: RemoteWake> MeshFanout<W> {
  /// Builds an empty mesh target set.
  #[must_use]
  pub(crate) fn new() -> Self {
    Self {
      peer_li: Vec::new(),
      remote_peer_li: Vec::new(),
    }
  }

  /// Adds one peer core inbox and its local wake signal when not linked yet.
  pub(crate) fn add_peer(&mut self, peer: Rc<RefCell<PubSubInbox<W>>>, wake: Rc<Notify>) {
    if !self.peer_li.iter().any(|(held, _)| Rc::ptr_eq(held, &peer)) {
      self.peer_li.push((peer, wake));
    }
  }

  /// Registers one thread-safe producer handle of a remote worker core.
  pub(crate) fn add_remote_peer(&mut self, peer: PubSubPushHandle<W>) {
    self.remote_peer_li.push(peer);
  }

  /// Fans one event out to every linked peer core.
  ///
  /// # Errors
  ///
  /// Returns the first cross-core wake failure instead of folding it away.
  pub(crate) fn publish(&self, event: &MeshEvent) -> Result<()> {
    for (peer, wake) in &self.peer_li {
      peer.borrow_mut().sender().push(event.clone())?;
      // A subscribed connection may be parked on its read side, so the mesh
      // arrival itself has to wake the peer core before any command reaches
      // it. The connection that drains the inbox resolves every local
      // subscriber and wakes its own session signal.
      wake.notify_one();
    }
    for peer in &self.remote_peer_li {
      peer.push(event.clone())?;
    }
    Ok(())
  }
}

impl Default for MeshFanout<NoopWake> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Delivers one message to every subscriber stored under `channel`.
fn deliver<F>(map: &HashMap<Vec<u8>, Vec<PubSubSub>>, channel: &[u8], mut push: F) -> usize
where
  F: FnMut(&PubSubSub),
{
  let Some(sub_li) = map.get(channel) else {
    return 0;
  };
  for sub in sub_li {
    push(sub);
  }
  sub_li.len()
}

/// Collects the keys of one index that match the optional glob.
fn matching_name_li(
  map: &HashMap<Vec<u8>, Vec<PubSubSub>>,
  pattern: Option<&[u8]>,
) -> Vec<Vec<u8>> {
  map
    .keys()
    .filter(|name| pattern.is_none_or(|glob| glob_match(glob, name)))
    .cloned()
    .collect()
}

impl<B: KvClient + 'static, W: RemoteWake + Clone> ValkeyServer<B, W> {
  /// Thread-safe producer handle of this core's mesh inbox.
  ///
  /// A topology launcher hands the handle to every sibling core before the
  /// core starts serving, which is what links the node-wide fan-out without
  /// any shared lock.
  #[must_use]
  pub fn mesh_sender(&self) -> PubSubPushHandle<W> {
    self.mesh_in.borrow().sender()
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Registers one remote worker core as a target of published messages.
  ///
  /// The handle owns its queue sender and stays valid for the process
  /// lifetime, so a publisher on this core copies each event into the remote
  /// inbox and wakes the parked target through its sleep gate.
  pub fn add_remote_peer(&self, peer: PubSubPushHandle<W>) {
    self.mesh_peer.borrow_mut().add_remote_peer(peer);
  }

  /// Links two worker cores so they exchange published messages.
  pub fn link_mesh(&self, other: &Self) {
    if Rc::ptr_eq(&self.mesh_in, &other.mesh_in) {
      return;
    }
    self
      .mesh_peer
      .borrow_mut()
      .add_peer(Rc::clone(&other.mesh_in), Rc::clone(&other.mesh_notify));
    other
      .mesh_peer
      .borrow_mut()
      .add_peer(Rc::clone(&self.mesh_in), Rc::clone(&self.mesh_notify));
  }

  /// Drains the cross-core inbox into the local subscriber registry.
  pub(crate) fn pump_mesh(&self) {
    let event_li = self.mesh_in.borrow_mut().drain();
    if event_li.is_empty() {
      return;
    }
    // Every drained event releases the parked readers of this core once, so a
    // push that raced a running command boundary is never left sleeping.
    self.mesh_notify.notify_one();
    for event in &event_li {
      match event {
        MeshEvent::Pub(message) => {
          self.pubsub.borrow_mut().deliver_local(
            message.tenant_id,
            message.is_shard,
            &message.channel,
            &message.payload,
          );
        }
        // A peer core's replica progress feeds the `WAIT` summary of this core,
        // and any parked waiter rechecks the projection gate.
        MeshEvent::Repl(prog) => {
          self.peer_repl.borrow_mut().insert(
            (prog.scope.0, prog.scope.1, u64::from(prog.from_core)),
            prog.clone(),
          );
          self.mesh_notify.notify_one();
        }
      }
    }
  }

  /// Publishes one message from this core on behalf of one tenant.
  ///
  /// # Errors
  ///
  /// Returns the cross-core wake failure of any peer.
  pub(crate) fn pubsub_publish(
    &self,
    tenant_id: TenantId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> Result<usize> {
    let local = self
      .pubsub
      .borrow_mut()
      .deliver_local(tenant_id, is_shard, channel, payload);
    let event = MeshEvent::Pub(MeshPub {
      tenant_id,
      is_shard,
      channel: channel.to_vec(),
      payload: payload.to_vec(),
    });
    self.mesh_peer.borrow().publish(&event)?;
    Ok(local)
  }

  /// Replicas of every sibling core that acknowledged at least `offset`.
  ///
  /// Each summary counts one attachment per sending core, so two cores with
  /// one replica each report two replicas, not the maximum of one, and every
  /// attachment counts only through its own acknowledged offset.
  #[must_use]
  pub(crate) fn peer_acked(&self, tenant_id: u64, db_id: u64, offset: u64) -> usize {
    self
      .peer_repl
      .borrow()
      .values()
      .filter(|prog| prog.scope == (tenant_id, db_id))
      .map(|prog| {
        prog
          .ack_offset_li
          .iter()
          .filter(|ack| **ack >= offset)
          .count()
      })
      .sum()
  }

  /// Newest projection watermark any sibling reported for one scope.
  #[must_use]
  pub(crate) fn peer_resolved_max(&self, tenant_id: u64, db_id: u64) -> u64 {
    self
      .peer_repl
      .borrow()
      .values()
      .filter(|prog| prog.scope == (tenant_id, db_id))
      .map(|prog| prog.resolved_ts)
      .max()
      .unwrap_or(0)
  }

  /// Broadcasts this core's replication progress to every linked core.
  ///
  /// # Errors
  ///
  /// Returns the cross-core wake failure of any peer.
  pub(crate) fn broadcast_repl_progress(
    &self,
    scope: (u64, u64),
    ack_offset_li: Vec<u64>,
    resolved_ts: u64,
  ) -> Result<()> {
    let event = MeshEvent::Repl(ReplProg {
      scope,
      from_core: self.core_id(),
      ack_offset_li,
      resolved_ts,
    });
    self.mesh_peer.borrow().publish(&event)
  }

  /// Resolves when the session or its core receives a pub/sub push.
  ///
  /// The future is used by the active loop, so a subscribed connection parked on
  /// its read side wakes as soon as a local publish targets it, a peer core
  /// pushes into this core's mesh inbox, or the shared queue's own waker fires
  /// on a remote arrival.
  pub async fn await_push(&self, session: &ValkeySession) {
    let session_wake = session.pubsub.wake();
    // A queued event resolves at once; otherwise the loop parks on the two
    // local signals and never borrows the inbox across the await, so several
    // parked connections of one core share it safely. A push that lands while
    // the core runs reaches the next command boundary's drain, and a push
    // that lands while the core parks fires the executor sleep gate, which
    // re-polled this future exactly to recheck the queue.
    if self.mesh_in.borrow_mut().has_pending() {
      return;
    }
    select(session_wake.notified(), self.mesh_notify.notified()).await;
  }

  /// Applies cross-core messages and encodes every pending push of one session.
  ///
  /// # Errors
  ///
  /// Returns a reply-encoding failure.
  pub fn take_push(&self, session: &mut ValkeySession, out: &mut LocalBufMut) -> Result<()> {
    self.pump_mesh();
    let version = session.version;
    session.pubsub.drain(version, out)
  }

  /// Applies one CDC key event to the watch stamps and shard subscribers.
  ///
  /// Every watched scope of `tenant_id` whose key bytes equal the event key is
  /// bumped, so a later `EXEC` observes the conflict. A [`WatchKind::Generic`]
  /// event additionally fans out an invalidation message on the shard channel
  /// named by the key, restricted to the same tenant.
  pub fn on_watch_event(&self, tenant_id: TenantId, event: &WatchEvent) -> Result<usize> {
    let Some(key) = event.key() else {
      return Ok(0);
    };
    self.watch.borrow_mut().touch_key(tenant_id, key);
    if event.kind == WatchKind::Generic {
      // A failed cross-core wake must reach the caller: the local watch stamp
      // is already bumped, but a peer core may now miss the invalidation.
      return self.pubsub_publish(tenant_id, true, key, key);
    }
    Ok(0)
  }

  /// Builds a control handle that applies CDC changes to this core's state.
  ///
  /// The handle clones only shared `Rc` state, so a daemon CDC consumer can
  /// keep it while the listener owns the server itself.
  pub fn cdc_handle(&self) -> ValkeyCdcHandle<B> {
    ValkeyCdcHandle {
      pubsub: Rc::clone(&self.pubsub),
      script_epoch: Rc::clone(&self.script_epoch),
      watch: Rc::clone(&self.watch),
      active: Rc::clone(&self.active),
      backend: Rc::clone(&self.backend),
      lua: Rc::clone(&self.lua),
      acl_sync: Rc::clone(&self.acl_sync),
      auth: Rc::clone(&self.auth),
      node_id: self.node_id(),
      core_id: self.core_id(),
    }
  }

  /// Applies one cross-node CDC event to the blocked-consumer registry.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> Result<usize> {
    self.cdc_handle().apply_watch_event(event)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> Result<usize> {
    self.cdc_handle().apply_cdc_change(change)
  }
}
