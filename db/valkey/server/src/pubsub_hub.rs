//! Per-core pub/sub fan-out and cross-core delivery through `hio_mesh`.
//!
//! Subscribers are indexed by exact channel, glob pattern and shard channel.
//! A local publish walks the matching indexes and pushes a typed message into
//! every subscriber outbox. A publish that has to reach another worker core is
//! copied into that core's `MpscInbox`; the owner drains it on its next command
//! and resolves the local subscribers, so no lock or atomic sits on the hot
//! path. A CDC [`WatchEvent`] reuses the shard channel as its invalidation
//! transport and also bumps the snapshot stamp of every watched key.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_cdc::{WatchEvent, WatchKind};
use hio_mesh::MpscInbox;
use ihash::{HashMap, HashMapExt};

use crate::{
  acl_host::key_glob_match,
  pubsub::{PubSubPush, SubKind},
  server::ValkeyServer,
};

/// One subscribed client and the outbox of its session.
#[derive(Clone)]
pub(crate) struct PubSubSub {
  /// Client identifier of the subscriber.
  pub client_id: u64,
  /// Outbox shared with the session.
  pub outbox: Rc<RefCell<Vec<PubSubPush>>>,
}

/// One message crossing a core boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MeshPub {
  /// Whether the channel is a shard channel.
  pub is_shard: bool,
  /// Published channel or shard channel.
  pub channel: Vec<u8>,
  /// Message payload.
  pub payload: Vec<u8>,
}

/// Receive side of one worker core's mesh inbox.
pub(crate) struct PubSubInbox {
  inbox: MpscInbox<MeshPub>,
}

impl PubSubInbox {
  /// Builds an empty inbox.
  #[must_use]
  pub fn new() -> Self {
    Self {
      inbox: MpscInbox::new(),
    }
  }

  /// Pushes one message into the owning core.
  fn push(&self, message: MeshPub) {
    self.inbox.push(message);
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
    Self::new()
  }
}

/// Subscription registry of one worker core.
pub(crate) struct PubSubHub {
  exact: HashMap<Vec<u8>, Vec<PubSubSub>>,
  pattern: HashMap<Vec<u8>, Vec<PubSubSub>>,
  shard: HashMap<Vec<u8>, Vec<PubSubSub>>,
  peer_li: Vec<Rc<PubSubInbox>>,
}

impl PubSubHub {
  /// Builds an empty hub with no mesh peers.
  #[must_use]
  pub fn new() -> Self {
    Self {
      exact: HashMap::new(),
      pattern: HashMap::new(),
      shard: HashMap::new(),
      peer_li: Vec::new(),
    }
  }

  /// Registers one subscription.
  pub(crate) fn subscribe(
    &mut self,
    kind: SubKind,
    client_id: u64,
    outbox: Rc<RefCell<Vec<PubSubPush>>>,
    name: &[u8],
  ) {
    let map = self.map_mut(kind);
    let sub_li = map.entry(name.to_vec()).or_default();
    if sub_li.iter().any(|sub| sub.client_id == client_id) {
      return;
    }
    sub_li.push(PubSubSub { client_id, outbox });
  }

  /// Removes one subscription.
  pub(crate) fn unsubscribe(&mut self, kind: SubKind, client_id: u64, name: &[u8]) {
    let map = self.map_mut(kind);
    if let Some(sub_li) = map.get_mut(name) {
      sub_li.retain(|sub| sub.client_id != client_id);
      if sub_li.is_empty() {
        map.remove(name);
      }
    }
  }

  /// Removes every subscription of one client.
  pub(crate) fn remove_client(&mut self, client_id: u64) {
    for map in [&mut self.exact, &mut self.pattern, &mut self.shard] {
      map.retain(|_, sub_li| {
        sub_li.retain(|sub| sub.client_id != client_id);
        !sub_li.is_empty()
      });
    }
  }

  /// Adds one peer core inbox when it is not linked yet.
  fn add_peer(&mut self, peer: Rc<PubSubInbox>) {
    if !self.peer_li.iter().any(|held| Rc::ptr_eq(held, &peer)) {
      self.peer_li.push(peer);
    }
  }

  /// Publishes one message to the local core and every peer core.
  pub(crate) fn publish(&mut self, is_shard: bool, channel: &[u8], payload: &[u8]) -> usize {
    let local = self.deliver_local(is_shard, channel, payload);
    let message = MeshPub {
      is_shard,
      channel: channel.to_vec(),
      payload: payload.to_vec(),
    };
    for peer in &self.peer_li {
      peer.push(message.clone());
    }
    local
  }

  /// Resolves the local subscribers of one published message.
  pub(crate) fn deliver_local(&mut self, is_shard: bool, channel: &[u8], payload: &[u8]) -> usize {
    if is_shard {
      return deliver(&self.shard, channel, |sub| {
        sub.outbox.borrow_mut().push(PubSubPush::Shard {
          channel: channel.to_vec(),
          payload: payload.to_vec(),
        });
      });
    }
    let mut cnt = deliver(&self.exact, channel, |sub| {
      sub.outbox.borrow_mut().push(PubSubPush::Message {
        channel: channel.to_vec(),
        payload: payload.to_vec(),
      });
    });
    for (pattern, sub_li) in &self.pattern {
      if !key_glob_match(pattern, channel) {
        continue;
      }
      for sub in sub_li {
        sub.outbox.borrow_mut().push(PubSubPush::Pattern {
          pattern: pattern.clone(),
          channel: channel.to_vec(),
          payload: payload.to_vec(),
        });
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Exact channels with at least one subscriber, optionally filtered by glob.
  pub(crate) fn channel_li(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
    matching_name_li(&self.exact, pattern)
  }

  /// Shard channels with at least one subscriber, optionally filtered by glob.
  pub(crate) fn shard_channel_li(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
    matching_name_li(&self.shard, pattern)
  }

  /// Subscribers of one exact channel.
  pub(crate) fn channel_sub_cnt(&self, channel: &[u8]) -> usize {
    self.exact.get(channel).map_or(0, Vec::len)
  }

  /// Subscribers of one shard channel.
  pub(crate) fn shard_sub_cnt(&self, channel: &[u8]) -> usize {
    self.shard.get(channel).map_or(0, Vec::len)
  }

  /// Number of distinct subscribed patterns.
  pub(crate) fn pattern_cnt(&self) -> usize {
    self.pattern.len()
  }

  /// Mutable index of one subscription class.
  fn map_mut(&mut self, kind: SubKind) -> &mut HashMap<Vec<u8>, Vec<PubSubSub>> {
    match kind {
      SubKind::Chan => &mut self.exact,
      SubKind::Pattern => &mut self.pattern,
      SubKind::Shard => &mut self.shard,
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

impl ValkeyServer {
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
      hub.deliver_local(message.is_shard, &message.channel, &message.payload);
    }
  }

  /// Publishes one message from this core.
  pub(crate) fn pubsub_publish(&self, is_shard: bool, channel: &[u8], payload: &[u8]) -> usize {
    self.pubsub.borrow_mut().publish(is_shard, channel, payload)
  }

  /// Applies one CDC key event to the watch stamps and shard subscribers.
  ///
  /// Every watched scope whose key bytes equal the event key is bumped, so a
  /// later `EXEC` observes the conflict. A [`WatchKind::Generic`] event
  /// additionally fans out an invalidation message on the shard channel named
  /// by the key.
  pub fn on_watch_event(&self, event: &WatchEvent) -> usize {
    let Some(key) = event.key() else {
      return 0;
    };
    self.watch.borrow_mut().touch_event(key);
    if event.kind == WatchKind::Generic {
      return self.pubsub_publish(true, key, key);
    }
    0
  }
}
