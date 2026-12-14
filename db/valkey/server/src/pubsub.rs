//! Session-local pub/sub subscription bookkeeping and push encoding.
//!
//! A session owns the names it subscribed to and one outbox shared with the
//! per-core [`crate::pubsub_hub::PubSubHub`]. The hub pushes a typed message
//! into the outbox; the session encodes it with its own RESP dialect, so one
//! publish can feed RESP2 arrays and RESP3 push frames at the same time.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::TenantId;
use anydb_valkey_proto::{RespVersion, put_bulk, put_push_len};
use hio_buf::LocalBufMut;
use hio_sync::Notify;

use crate::{error::Result, pubsub_hub::PubSubHub};

/// One subscribed client and the outbox of its session.
#[derive(Clone)]
pub(crate) struct PubSubSub {
  /// Client identifier of the subscriber.
  pub client_id: u64,
  /// Outbox shared with the session.
  pub outbox: Rc<RefCell<Vec<PubSubPush>>>,
  /// Wake signal shared with the parked active loop of the session.
  pub wake: Rc<Notify>,
}

/// Subscription class of one channel name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubKind {
  /// Exact channel.
  Chan,
  /// Glob pattern.
  Pattern,
  /// Shard channel.
  Shard,
}

/// One out-of-band message queued for a subscriber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PubSubPush {
  /// `message` delivered to an exact channel subscriber.
  Message {
    /// Published channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
  /// `pmessage` delivered to a pattern subscriber.
  Pattern {
    /// Pattern that matched.
    pattern: Vec<u8>,
    /// Published channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
  /// `smessage` delivered to a shard channel subscriber.
  Shard {
    /// Published shard channel.
    channel: Vec<u8>,
    /// Message payload.
    payload: Vec<u8>,
  },
}

impl PubSubPush {
  /// Encodes this message as a RESP2 array or a RESP3 push frame.
  fn encode(&self, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
    match self {
      Self::Message { channel, payload } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(b"message"))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
      Self::Pattern {
        pattern,
        channel,
        payload,
      } => {
        put_push_len(out, version, 4)?;
        put_bulk(out, Some(b"pmessage"))?;
        put_bulk(out, Some(pattern))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
      Self::Shard { channel, payload } => {
        put_push_len(out, version, 3)?;
        put_bulk(out, Some(b"smessage"))?;
        put_bulk(out, Some(channel))?;
        put_bulk(out, Some(payload))?;
      }
    }
    Ok(())
  }
}

/// Pub/sub state of one session.
pub struct PubSubState {
  /// Exact channel subscriptions in subscribe order.
  chan_li: Vec<Vec<u8>>,
  /// Pattern subscriptions in subscribe order.
  pat_li: Vec<Vec<u8>>,
  /// Shard channel subscriptions in subscribe order.
  shard_li: Vec<Vec<u8>>,
  /// Messages queued by publishers of this core.
  outbox: Rc<RefCell<Vec<PubSubPush>>>,
  /// Wake signal used by the hub to resume a parked active loop.
  wake: Rc<Notify>,
  /// Hub shared with the owning server core.
  hub: Option<Rc<RefCell<PubSubHub>>>,
  /// Client identifier used as the subscriber key of the hub.
  client_id: u64,
  /// Tenant owning every held subscription.
  tenant_id: TenantId,
}

impl PubSubState {
  /// Builds an empty, unattached subscription state.
  #[must_use]
  pub fn new() -> Self {
    Self {
      chan_li: Vec::new(),
      pat_li: Vec::new(),
      shard_li: Vec::new(),
      outbox: Rc::new(RefCell::new(Vec::new())),
      wake: Rc::new(Notify::new()),
      hub: None,
      client_id: 0,
      tenant_id: TenantId::new(0),
    }
  }

  /// Wake signal shared with the hub and the active loop.
  #[inline]
  pub(crate) fn wake(&self) -> &Notify {
    &self.wake
  }

  /// Binds this session to its core hub under the current tenant.
  ///
  /// Re-attaching to the same hub, client and tenant is a no-op. Any other
  /// change deregisters the old client key first; a tenant change additionally
  /// drops the held names and queued messages, so a re-authenticated session
  /// can never observe a subscription of its previous identity.
  pub(crate) fn attach(
    &mut self,
    hub: &Rc<RefCell<PubSubHub>>,
    client_id: u64,
    tenant_id: TenantId,
  ) {
    let same_hub = self.hub.as_ref().is_some_and(|old| Rc::ptr_eq(old, hub));
    if same_hub && self.client_id == client_id && self.tenant_id == tenant_id {
      return;
    }
    if let Some(old) = &self.hub {
      old
        .borrow_mut()
        .remove_client(self.tenant_id, self.client_id);
    }
    if self.tenant_id != tenant_id {
      self.chan_li.clear();
      self.pat_li.clear();
      self.shard_li.clear();
      self.outbox.borrow_mut().clear();
    }
    self.hub = Some(Rc::clone(hub));
    self.client_id = client_id;
    self.tenant_id = tenant_id;
    let mut hub = hub.borrow_mut();
    let sub = PubSubSub {
      client_id,
      outbox: Rc::clone(&self.outbox),
      wake: Rc::clone(&self.wake),
    };
    for name in &self.chan_li {
      hub.subscribe(SubKind::Chan, tenant_id, name, sub.clone());
    }
    for name in &self.pat_li {
      hub.subscribe(SubKind::Pattern, tenant_id, name, sub.clone());
    }
    for name in &self.shard_li {
      hub.subscribe(SubKind::Shard, tenant_id, name, sub.clone());
    }
  }

  /// Subscription count reported by one acknowledgement.
  ///
  /// Channel and pattern acknowledgements count both classes together, while
  /// a shard acknowledgement reports only shard subscriptions, matching the
  /// two independent counters of the Valkey client state.
  #[must_use]
  pub(crate) fn ack_cnt(&self, kind: SubKind) -> usize {
    match kind {
      SubKind::Chan | SubKind::Pattern => self.chan_li.len() + self.pat_li.len(),
      SubKind::Shard => self.shard_li.len(),
    }
  }

  /// Whether the session holds at least one subscription.
  #[must_use]
  pub fn has_any(&self) -> bool {
    !self.chan_li.is_empty() || !self.pat_li.is_empty() || !self.shard_li.is_empty()
  }

  /// Adds one subscription and registers it with the hub.
  pub(crate) fn subscribe(&mut self, kind: SubKind, name: &[u8]) {
    let name_li = match kind {
      SubKind::Chan => &mut self.chan_li,
      SubKind::Pattern => &mut self.pat_li,
      SubKind::Shard => &mut self.shard_li,
    };
    if name_li.iter().any(|held| held.as_slice() == name) {
      return;
    }
    name_li.push(name.to_vec());
    if let Some(hub) = &self.hub {
      let sub = PubSubSub {
        client_id: self.client_id,
        outbox: Rc::clone(&self.outbox),
        wake: Rc::clone(&self.wake),
      };
      hub.borrow_mut().subscribe(kind, self.tenant_id, name, sub);
    }
  }

  /// Removes one subscription and deregisters it from the hub.
  pub(crate) fn unsubscribe(&mut self, kind: SubKind, name: &[u8]) {
    let name_li = match kind {
      SubKind::Chan => &mut self.chan_li,
      SubKind::Pattern => &mut self.pat_li,
      SubKind::Shard => &mut self.shard_li,
    };
    name_li.retain(|held| held.as_slice() != name);
    if let Some(hub) = &self.hub {
      hub
        .borrow_mut()
        .unsubscribe(kind, self.tenant_id, self.client_id, name);
    }
  }

  /// Removes every subscription of one class and returns the dropped names.
  pub(crate) fn unsubscribe_all(&mut self, kind: SubKind) -> Vec<Vec<u8>> {
    let name_li = match kind {
      SubKind::Chan => take(&mut self.chan_li),
      SubKind::Pattern => take(&mut self.pat_li),
      SubKind::Shard => take(&mut self.shard_li),
    };
    if let Some(hub) = &self.hub {
      let mut hub = hub.borrow_mut();
      for name in &name_li {
        hub.unsubscribe(kind, self.tenant_id, self.client_id, name);
      }
    }
    name_li
  }

  /// Drops every subscription, including the hub registration.
  pub(crate) fn detach_all(&mut self) {
    self.chan_li.clear();
    self.pat_li.clear();
    self.shard_li.clear();
    self.outbox.borrow_mut().clear();
    if let Some(hub) = &self.hub {
      hub
        .borrow_mut()
        .remove_client(self.tenant_id, self.client_id);
    }
  }

  /// Appends every queued message to `out` in the session dialect.
  pub(crate) fn drain(&mut self, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
    let push_li = take(&mut *self.outbox.borrow_mut());
    for message in &push_li {
      message.encode(version, out)?;
    }
    Ok(())
  }
}

impl Default for PubSubState {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for PubSubState {
  fn drop(&mut self) {
    if let Some(hub) = self.hub.take()
      && let Ok(mut hub) = hub.try_borrow_mut()
    {
      hub.remove_client(self.tenant_id, self.client_id);
    }
  }
}
