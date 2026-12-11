//! Per-core pub/sub fan-out and cross-core delivery through `hio_mesh`.
//!
//! Subscribers are indexed by tenant, exact channel, glob pattern and shard
//! channel. A local publish walks the matching indexes of the publisher tenant
//! and pushes a typed message into every subscriber outbox; it also notifies the
//! session wake signal so a parked active loop flushes the frame at once. A
//! publish that has to reach another worker core is copied into that core's
//! `MpscInbox` and wakes the receiving core; the owner drains it on its next
//! boundary and resolves the local subscribers, so no lock or atomic sits on the
//! hot path. A CDC [`WatchEvent`] reuses the shard channel as its invalidation
//! transport and also bumps the snapshot stamp of every watched key.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_cdc::{CdcChange, WatchEvent, WatchKind, WatchPayload};
use anydb_kv::KvClient;
use anydb_valkey_lua::ScriptStore;
use hio::{IoResult, RemoteWake, rt::tuning::CoreState, select};
use hio_buf::LocalBufMut;
use hio_mesh::{CoreWakeGate, MpscInbox, MpscPush};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use crate::{
  acl_host::key_glob_match,
  backend::{ActiveSessionTable, TenantLuaState, ValkeyBackend},
  error::Result,
  meta_codec::{
    cdc_logical_key, client_core_id, decode_cancel_signal_tail, decode_epoch, decode_pubsub_value,
    pubsub_row_parts, script_epoch_key, user_key_scope,
  },
  pubsub::{PubSubPush, PubSubSub, SubKind},
  server::ValkeyServer,
  session::ValkeySession,
  txn::WatchStore,
};

/// One message crossing a core boundary.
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

/// Portable remote wake backed by a plain function pointer.
#[derive(Clone, Copy)]
struct MeshWake(fn() -> IoResult<()>);

impl RemoteWake for MeshWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    (self.0)()
  }
}

/// Receive side of one worker core's mesh inbox.
///
/// The inbox stays on its owner core; a producer on any thread holds a
/// [`PubSubPushHandle`] built from [`Self::handle`]. The optional sleep gate
/// turns a cross-core push into a core wake without polling, while the local
/// [`Notify`] wakes parked active loops of the same core.
pub struct PubSubInbox {
  inbox: MpscInbox<MeshPub>,
  wake: Rc<Notify>,
  remote: Option<CoreWakeGate<MeshWake>>,
}

impl PubSubInbox {
  /// Builds an empty inbox that wakes a parked subscriber on arrival.
  #[must_use]
  pub fn new(wake: Rc<Notify>) -> Self {
    Self {
      inbox: MpscInbox::new(),
      wake,
      remote: None,
    }
  }

  /// Attaches a standalone sleep gate of the owning core.
  ///
  /// The wake function is invoked only while the owner core is parked, so a
  /// running core never pays a system call for a cross-core push.
  #[must_use]
  pub fn with_remote(self, wake: fn() -> IoResult<()>) -> Self {
    self.with_remote_state(wake, CoreState::new())
  }

  /// Attaches a sleep gate that drives an existing executor [`CoreState`].
  ///
  /// The gate and the executor must share one state; a private second state
  /// never observes `CORE_SLEEPING`, so a parked core would miss every remote
  /// wake.
  #[must_use]
  pub fn with_remote_state(mut self, wake: fn() -> IoResult<()>, core_state: CoreState) -> Self {
    self.remote = Some(CoreWakeGate::new_with_state(MeshWake(wake), core_state));
    self
  }

  /// Wake signal shared with every active loop of the owning core.
  #[inline]
  pub(crate) fn wake(&self) -> &Notify {
    &self.wake
  }

  /// Creates a thread-safe producer handle for this inbox.
  ///
  /// The handle borrows the inbox, so an arena-owned (`'static`) inbox yields a
  /// `'static` handle that any pinned worker thread can push through.
  #[inline]
  #[must_use]
  pub fn handle(&self) -> PubSubPushHandle<'_> {
    PubSubPushHandle {
      push: self.inbox.producer(),
      remote: self.remote.as_ref(),
    }
  }

  /// Whether the inbox holds a queued or in-flight message.
  #[inline]
  #[must_use]
  pub fn has_pending(&self) -> bool {
    self.inbox.has_pending()
  }

  /// Arms the owning core for sleep and rechecks the inbox under a full barrier.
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
  #[inline]
  pub fn finish_sleep(&self) {
    if let Some(remote) = &self.remote {
      remote.finish_sleep();
    }
  }

  /// Pushes one message into the owning core from its own thread.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure instead of silently dropping it.
  fn push(&self, message: MeshPub) -> IoResult<()> {
    self.handle().push(message)?;
    // A subscribed connection may be parked on its read side, so the mesh
    // arrival itself has to wake the core before any command reaches it. One
    // wake is enough: the connection that runs `pump_mesh` resolves every
    // local subscriber and wakes their own session signals.
    self.wake.notify_one();
    Ok(())
  }

  /// Pops one queued message.
  #[inline]
  pub fn try_pop(&self) -> Option<MeshPub> {
    self.inbox.try_pop()
  }

  /// Drains every queued message.
  fn drain(&self) -> Vec<MeshPub> {
    let mut out_li = Vec::new();
    while let Some(message) = self.inbox.try_pop() {
      out_li.push(message);
    }
    out_li
  }
}

impl Default for PubSubInbox {
  #[inline]
  fn default() -> Self {
    Self::new(Rc::new(Notify::new()))
  }
}

/// Thread-safe producer half of one [`PubSubInbox`].
pub struct PubSubPushHandle<'a> {
  push: MpscPush<'a, MeshPub>,
  remote: Option<&'a CoreWakeGate<MeshWake>>,
}

impl PubSubPushHandle<'_> {
  /// Delivers one message and wakes the owner core while it is parked.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure; a silently dropped wake would leave a
  /// parked subscriber without the message until an unrelated event arrives.
  #[inline]
  pub fn push(&self, message: MeshPub) -> IoResult<()> {
    self.push.push(message);
    match self.remote {
      Some(remote) => remote.notify(),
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
  peer_li: Vec<Rc<PubSubInbox>>,
  remote_peer_li: Vec<PubSubPushHandle<'static>>,
}

impl PubSubHub {
  /// Builds an empty hub with no mesh peers.
  #[must_use]
  pub fn new() -> Self {
    Self {
      tenant: HashMap::new(),
      peer_li: Vec::new(),
      remote_peer_li: Vec::new(),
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

  /// Adds one peer core inbox when it is not linked yet.
  fn add_peer(&mut self, peer: Rc<PubSubInbox>) {
    if !self.peer_li.iter().any(|held| Rc::ptr_eq(held, &peer)) {
      self.peer_li.push(peer);
    }
  }

  /// Registers one thread-safe producer handle of a remote worker core.
  pub(crate) fn add_remote_peer(&mut self, peer: PubSubPushHandle<'static>) {
    self.remote_peer_li.push(peer);
  }

  /// Publishes one message to the local tenant and every peer core.
  ///
  /// # Errors
  ///
  /// Returns the first cross-core wake failure after the local fan-out.
  pub(crate) fn publish(
    &mut self,
    tenant_id: TenantId,
    is_shard: bool,
    channel: &[u8],
    payload: &[u8],
  ) -> Result<usize> {
    let local = self.deliver_local(tenant_id, is_shard, channel, payload);
    let message = MeshPub {
      tenant_id,
      is_shard,
      channel: channel.to_vec(),
      payload: payload.to_vec(),
    };
    for peer in &self.peer_li {
      peer.push(message.clone())?;
    }
    for peer in &self.remote_peer_li {
      peer.push(message.clone())?;
    }
    Ok(local)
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
      if !key_glob_match(pattern, channel) {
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
    .filter(|name| pattern.is_none_or(|glob| key_glob_match(glob, name)))
    .cloned()
    .collect()
}

impl<B: KvClient + 'static> ValkeyServer<B> {
  /// Registers one remote worker core as a target of published messages.
  ///
  /// The handle is produced by the remote core's inbox and stays valid for the
  /// process lifetime, so a publisher on this core copies each message into the
  /// remote inbox and wakes the parked target through its sleep gate.
  pub fn add_remote_peer(&self, peer: PubSubPushHandle<'static>) {
    self.pubsub.borrow_mut().add_remote_peer(peer);
  }

  /// Links two worker cores so they exchange published messages.
  pub fn link_mesh(&self, other: &Self) {
    if Rc::ptr_eq(&self.mesh_in, &other.mesh_in) {
      return;
    }
    self.pubsub.borrow_mut().add_peer(Rc::clone(&other.mesh_in));
    other.pubsub.borrow_mut().add_peer(Rc::clone(&self.mesh_in));
  }

  /// Drains the cross-core inbox into the local subscriber registry.
  pub(crate) fn pump_mesh(&self) {
    let message_li = self.mesh_in.drain();
    if message_li.is_empty() {
      return;
    }
    let mut hub = self.pubsub.borrow_mut();
    for message in &message_li {
      hub.deliver_local(
        message.tenant_id,
        message.is_shard,
        &message.channel,
        &message.payload,
      );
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
    self
      .pubsub
      .borrow_mut()
      .publish(tenant_id, is_shard, channel, payload)
  }

  /// Resolves when the session or its core receives a pub/sub push.
  ///
  /// The future is used by the active loop, so a subscribed connection parked on
  /// its read side wakes as soon as a local publish targets it or a peer core
  /// pushes a message into this core's mesh inbox.
  pub async fn await_push(&self, session: &ValkeySession) {
    let session_wake = session.pubsub.wake();
    let mesh_wake = self.mesh_in.wake();
    select(session_wake.notified(), mesh_wake.notified()).await;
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
  pub fn on_watch_event(&self, tenant_id: TenantId, event: &WatchEvent) -> usize {
    let Some(key) = event.key() else {
      return 0;
    };
    self.watch.borrow_mut().touch_event(tenant_id, key);
    if event.kind == WatchKind::Generic {
      // A failed cross-core wake still bumped the local watch stamp above; the
      // invalidation frame is optional for local subscribers.
      return self
        .pubsub_publish(tenant_id, true, key, key)
        .unwrap_or_default();
    }
    0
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
      acl_dirty: Rc::clone(&self.acl_dirty),
      node_id: self.node_id(),
      core_id: self.core_id(),
    }
  }

  /// Applies one cross-node CDC event to the blocked-consumer registry.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> usize {
    self.cdc_handle().apply_watch_event(event)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> usize {
    self.cdc_handle().apply_cdc_change(change)
  }
}

/// Shared control handle of one worker core's CDC-driven state.
///
/// It owns no engine of its own: every field is a clone of the listener's
/// shared `Rc`, so applying a change reaches the exact sessions, subscribers
/// and waiters the listener serves.
pub struct ValkeyCdcHandle<B: KvClient + 'static> {
  pubsub: Rc<RefCell<PubSubHub>>,
  script_epoch: Rc<RefCell<HashMap<TenantId, u64>>>,
  watch: Rc<RefCell<WatchStore>>,
  active: Rc<ActiveSessionTable>,
  backend: Rc<ValkeyBackend<B>>,
  lua: Rc<RefCell<HashMap<TenantId, TenantLuaState>>>,
  acl_dirty: Rc<RefCell<ihash::HashSet<TenantId>>>,
  node_id: u64,
  core_id: u32,
}

impl<B: KvClient + 'static> ValkeyCdcHandle<B> {
  /// Compute node identifier owning this handle.
  #[inline]
  #[must_use]
  pub const fn node_id(&self) -> u64 {
    self.node_id
  }

  /// Wakes the blocked consumers of one changed physical key.
  ///
  /// Only a real `M` metadata row with a logical key after its fixed head can
  /// match a registered waiter; a versioned data row never does.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> usize {
    let Some(key) = event.key() else {
      return 0;
    };
    let Some((tenant_id, db_id)) = user_key_scope(key) else {
      return 0;
    };
    let Some(logical) = cdc_logical_key(key) else {
      return 0;
    };
    // A cross-node CDC row invalidates the watched scope with the logical key
    // the transaction registered, so `EXEC` observes the conflict.
    self.watch.borrow_mut().touch_event(tenant_id, logical);
    let Some(queue) = self
      .backend
      .get_cached_queue(tenant_id, DatabaseId::new(db_id))
    else {
      return 0;
    };
    if queue.blocked_cnt() == 0 {
      return 0;
    }
    let translated = WatchEvent {
      payload: WatchPayload::Key(logical.to_vec()),
      resolved_ts: event.resolved_ts,
      kind: event.kind,
    };
    queue.on_watch_event(&translated)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  ///
  /// A catalog `SYS_CANCEL_SIGNAL` row addressed to this node carries a
  /// cross-node `CLIENT KILL`; a `SYS_VALKEY_PUBSUB` row carries a peer
  /// publication; a `SYS_VALKEY_FUNC` or epoch-key `SYS_VALKEY_SCRIPT` row
  /// invalidates exactly one tenant's registry; a metadata row change wakes the
  /// blocked queues with the kind implied by its persisted container type.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> usize {
    let key = change.key.as_slice();
    if let Some((tenant_id, engine, ..)) = anydb_tenant::parse_acl_doc_key(key)
      && engine == EngineKind::Valkey
    {
      self.acl_dirty.borrow_mut().insert(tenant_id);
      return 1;
    }
    if key.starts_with(&cancel_signal_prefix(self.node_id)) {
      let Some(value) = change.value.as_deref() else {
        return 0;
      };
      let Ok((tenant_id, client_id)) = decode_cancel_signal_tail(self.node_id, key) else {
        return 0;
      };
      if client_core_id(client_id) != self.core_id {
        return 0;
      }
      // The fixed signal value binds the same client and must carry only the
      // trusted authentication mode; a forged publication cannot reach here.
      let Ok(signal) = CancelSignal::decode(value) else {
        return 0;
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || u64::from(signal.pid) != (client_id & u64::from(u32::MAX))
      {
        return 0;
      }
      return usize::from(self.active.kill_by_id(tenant_id, client_id) > 0);
    }
    if key.starts_with(anydb_valkey_store::SYS_VALKEY_PUBSUB) {
      let Some(value) = change.value.as_deref() else {
        return 0;
      };
      let Ok((tenant_id, is_shard, channel)) = pubsub_row_parts(key) else {
        return 0;
      };
      let Ok((origin_node, _origin_core, payload)) = decode_pubsub_value(value) else {
        return 0;
      };
      // This node already fanned the row out to every local core before the
      // CDC feed observed it, so the whole node skips the echo.
      if origin_node == self.node_id {
        return 0;
      }
      return self
        .pubsub
        .borrow_mut()
        .deliver_local(tenant_id, is_shard, &channel, payload);
    }
    if let Some(tenant_id) =
      anydb_valkey_store::system_key_tenant(anydb_valkey_store::SYS_VALKEY_FUNC, key)
    {
      if let Some(state) = self.lua.borrow_mut().get_mut(&tenant_id) {
        state.registry = Rc::new(anydb_valkey_lua::FunctionRegistry::new());
        state.func_epoch = 0;
        state.last_sync_ms = 0;
      }
      return 1;
    }
    if let Some(tenant_id) =
      anydb_valkey_store::system_key_tenant(anydb_valkey_store::SYS_VALKEY_SCRIPT, key)
    {
      // Only the flush epoch row invalidates the cache; a `SCRIPT LOAD` row
      // must not self-clear, and another tenant must never be touched.
      if key != script_epoch_key(tenant_id).as_slice() {
        return 0;
      }
      let mut map = self.script_epoch.borrow_mut();
      let Some(value) = change.value.as_deref() else {
        return 0;
      };
      let Ok(epoch) = decode_epoch(Some(value)) else {
        return 0;
      };
      map.insert(tenant_id, epoch);
      drop(map);
      if let Some(state) = self.lua.borrow_mut().get_mut(&tenant_id) {
        state.script_store = Rc::new(ScriptStore::new());
      }
      return 1;
    }
    if change.value.is_none() {
      return 0;
    }
    let Some(meta) = cdc_logical_key(key) else {
      return 0;
    };
    if let Some(scoped) = user_key_scope(key) {
      self.watch.borrow_mut().touch_event(scoped.0, meta);
    }
    let Ok(decoded) = anydb_valkey_store::decode_meta(change.value.as_deref().unwrap_or_default())
    else {
      return 0;
    };
    let kind = match decoded.kind {
      anydb_valkey_store::ValkeyType::List | anydb_valkey_store::ValkeyType::ZSet => {
        WatchKind::BlockingList
      }
      anydb_valkey_store::ValkeyType::Stream => WatchKind::StreamRead,
      _ => return 0,
    };
    let Some(scoped) = user_key_scope(key) else {
      return 0;
    };
    let Some(queue) = self
      .backend
      .get_cached_queue(scoped.0, DatabaseId::new(scoped.1))
    else {
      return 0;
    };
    if queue.blocked_cnt() == 0 {
      return 0;
    }
    queue.on_watch_event(&WatchEvent {
      payload: WatchPayload::Key(meta.to_vec()),
      resolved_ts: change.commit_ts,
      kind,
    })
  }
}
