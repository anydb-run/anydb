//! Bounded single-core Pub/Sub hub scoped by `(org_id, resource_id)`.
//!
//! Uses `ihash` maps, `Rc<[u8]>` payload sharing, and bounded per-subscriber
//! ring queues. Every cleanup path (unsubscribe, slow-client eviction, and
//! `SubHandle` drop) shares the same removal logic so zero entries leak.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_proto::{self as proto, RespVersion};
use byte_wild::glob_match;
use hio_buf::LocalBufMut;
use hio_sync::{Notified, Notify};
use ihash::HashSet;

use super::{
  auth::{channel_visible, pattern_visible},
  frame::PubSubFrame,
  queue::SubQueue,
  state::{HubState, ScopeTable, SubRecord},
};
use crate::{Access, Failure, cmd::ResolveErr};

/// Isolation scope identifying one logical Valkey resource.
///
/// Pub/Sub channels are isolated per tenant and resource, while remaining shared
/// across `SELECT` database numbers inside the same resource (matching Valkey).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PubSubScope {
  pub org_id: u64,
  pub resource_id: u64,
}

impl PubSubScope {
  /// Builds an isolation scope from raw tenant and resource identifiers.
  #[must_use]
  pub const fn new(org_id: u64, resource_id: u64) -> Self {
    Self {
      org_id,
      resource_id,
    }
  }

  /// Builds an isolation scope from typed session identifiers.
  #[must_use]
  pub const fn from_ids(org: OrgId, resource: DatabaseId) -> Self {
    Self {
      org_id: org.get(),
      resource_id: resource.get(),
    }
  }
}

/// Bounded capacity settings for one worker-local [`PubSubHub`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PubSubLimits {
  /// Maximum live subscriber handles across all scopes on this worker.
  pub max_subscribers_global: usize,
  /// Maximum live subscriber handles inside one scope.
  pub max_subscribers_per_scope: usize,
  /// Maximum distinct exact channels tracked inside one scope.
  pub max_channels_per_scope: usize,
  /// Maximum distinct patterns tracked inside one scope.
  pub max_patterns_per_scope: usize,
  /// Maximum combined exact + pattern subscriptions held by one subscriber.
  pub max_subs_per_client: usize,
  /// Maximum queued push frames buffered for one subscriber.
  pub max_queue_msgs: usize,
  /// Maximum queued push frame wire bytes buffered for one subscriber.
  pub max_queue_bytes: usize,
}

impl Default for PubSubLimits {
  fn default() -> Self {
    Self {
      max_subscribers_global: 4096,
      max_subscribers_per_scope: 1024,
      max_channels_per_scope: 4096,
      max_patterns_per_scope: 1024,
      max_subs_per_client: 1024,
      max_queue_msgs: 1024,
      max_queue_bytes: 4 * 1024 * 1024,
    }
  }
}

/// Error returned by Pub/Sub registration, subscription, and dispatch calls.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PubSubError {
  #[error("NOPERM access denied")]
  Denied,
  #[error("ERR too many pubsub subscriptions")]
  LimitExceeded,
  #[error("ERR subscriber disconnected due to output buffer overflow")]
  ClientClosed,
  #[error("ERR internal pubsub id exhausted")]
  IdExhausted,
  #[error("ERR syntax error")]
  Syntax,
  #[error("ERR unsupported command")]
  Unsupported,
}

impl PubSubError {
  /// Returns the Valkey wire error body matching this failure.
  #[must_use]
  pub const fn wire_message(self) -> &'static str {
    match self {
      Self::Denied => "NOPERM access denied",
      Self::LimitExceeded => "ERR too many pubsub subscriptions",
      Self::ClientClosed => "ERR subscriber disconnected due to output buffer overflow",
      Self::IdExhausted => "ERR internal pubsub id exhausted",
      Self::Syntax => "ERR syntax error",
      Self::Unsupported => "ERR unsupported command",
    }
  }
}

impl From<ResolveErr> for PubSubError {
  fn from(err: ResolveErr) -> Self {
    match err {
      ResolveErr::Syntax => Self::Syntax,
      ResolveErr::Unsupported | ResolveErr::NotAllowed => Self::Unsupported,
    }
  }
}

impl From<PubSubError> for Failure {
  fn from(err: PubSubError) -> Self {
    Self::Command(err.wire_message())
  }
}

/// Result summary of one `PUBLISH` operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishOutcome {
  /// Number of `message` and `pmessage` frames enqueued across surviving subscribers.
  pub receivers: usize,
  /// Number of slow subscribers evicted because their bounded queue overflowed.
  pub evicted_slow: usize,
}

/// Live cardinality snapshot used for observability and leak checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PubSubStats {
  pub subscribers: usize,
  pub scopes: usize,
  pub channels: usize,
  pub patterns: usize,
  pub total_channel_subs: usize,
  pub pattern_subs: usize,
}

struct HubInner {
  limits: PubSubLimits,
  state: RefCell<HubState>,
}

/// Cloneable single-core handle to the bounded Pub/Sub hub.
#[derive(Clone)]
pub struct PubSubHub {
  inner: Rc<HubInner>,
}

impl Default for PubSubHub {
  fn default() -> Self {
    Self::new(PubSubLimits::default())
  }
}

impl PubSubHub {
  /// Creates an empty Pub/Sub hub enforcing `limits`.
  #[must_use]
  pub fn new(limits: PubSubLimits) -> Self {
    Self {
      inner: Rc::new(HubInner {
        limits,
        state: RefCell::new(HubState::new()),
      }),
    }
  }

  /// Registers a subscriber handle inside `scope` bounded by `prefix`.
  pub fn register(&self, scope: PubSubScope, prefix: &[u8]) -> CoreResult<SubHandle, PubSubError> {
    let data = self
      .inner
      .state
      .borrow_mut()
      .register(&self.inner.limits, scope, prefix)?;
    Ok(SubHandle {
      hub: self.clone(),
      id: data.id,
      scope: data.scope,
      queue: data.queue,
      signal: data.signal,
      overflowed: data.overflowed,
    })
  }

  /// Publishes `payload` to every authorized matching exact and pattern subscriber
  /// inside `scope`, evicting any slow subscriber whose bounded queue overflows.
  pub fn publish(&self, scope: &PubSubScope, channel: &[u8], payload: &[u8]) -> PublishOutcome {
    let (outcome, to_wake) = self
      .inner
      .state
      .borrow_mut()
      .publish_collect(scope, channel, payload);
    for signal in to_wake {
      signal.notify_one();
    }
    outcome
  }

  /// Returns sorted active exact channel names visible to `access` and matching `pattern`.
  #[must_use]
  pub fn active_channels(
    &self,
    scope: &PubSubScope,
    access: &Access,
    pattern: Option<&[u8]>,
  ) -> Vec<Vec<u8>> {
    let state = self.inner.state.borrow();
    let Some(table) = state.scopes.get(scope) else {
      return Vec::new();
    };
    let mut out: Vec<Vec<u8>> = table
      .channels
      .keys()
      .filter(|ch| channel_visible(access, ch) && pattern.is_none_or(|p| glob_match(p, ch)))
      .map(|ch| ch.as_ref().to_vec())
      .collect();
    out.sort_unstable();
    out
  }

  /// Returns `(channel, exact_subscriber_count)` pairs for `channels` in request order.
  #[must_use]
  pub fn numsub(&self, scope: &PubSubScope, channels: &[&[u8]]) -> Vec<(Vec<u8>, usize)> {
    let state = self.inner.state.borrow();
    let table = state.scopes.get(scope);
    channels
      .iter()
      .map(|&ch| {
        let count = table
          .and_then(|t| t.channels.get(ch))
          .map_or(0, HashSet::len);
        (ch.to_vec(), count)
      })
      .collect()
  }

  /// Returns total `(client, pattern)` subscriptions inside `scope` visible to `access`.
  #[must_use]
  pub fn numpat(&self, scope: &PubSubScope, access: &Access) -> usize {
    let state = self.inner.state.borrow();
    let Some(table) = state.scopes.get(scope) else {
      return 0;
    };
    table
      .patterns
      .iter()
      .filter(|(pat, _)| pattern_visible(access, pat))
      .map(|(_, subs)| subs.len())
      .sum()
  }

  /// Returns aggregate live counts across all scopes.
  #[must_use]
  pub fn stats(&self) -> PubSubStats {
    let state = self.inner.state.borrow();
    let mut out = PubSubStats {
      subscribers: state.subscribers.len(),
      scopes: state.scopes.len(),
      channels: 0,
      patterns: 0,
      total_channel_subs: 0,
      pattern_subs: 0,
    };
    for table in state.scopes.values() {
      let s = table.stats();
      out.channels += s.channels;
      out.patterns += s.patterns;
      out.total_channel_subs += s.total_channel_subs;
      out.pattern_subs += s.pattern_subs;
    }
    out
  }

  /// Returns live counts for one scope.
  #[must_use]
  pub fn scope_stats(&self, scope: &PubSubScope) -> PubSubStats {
    self
      .inner
      .state
      .borrow()
      .scopes
      .get(scope)
      .map_or_else(PubSubStats::default, ScopeTable::stats)
  }

  fn drop_subscriber(&self, sub_id: u64) {
    let _ = self
      .inner
      .state
      .borrow_mut()
      .remove_subscriber(sub_id, false);
  }
}

/// Owned connection subscription handle that tears down all state on drop.
pub struct SubHandle {
  hub: PubSubHub,
  id: u64,
  scope: PubSubScope,
  queue: Rc<RefCell<SubQueue>>,
  signal: Rc<Notify>,
  overflowed: Rc<Cell<bool>>,
}

impl SubHandle {
  /// Returns this subscriber's worker-local id.
  #[must_use]
  pub const fn id(&self) -> u64 {
    self.id
  }

  /// Returns the isolation scope bound to this handle.
  #[must_use]
  pub const fn scope(&self) -> PubSubScope {
    self.scope
  }

  /// Returns total exact + pattern subscriptions currently held.
  #[must_use]
  pub fn subscription_count(&self) -> usize {
    self
      .hub
      .inner
      .state
      .borrow()
      .subscribers
      .get(&self.id)
      .map_or(0, SubRecord::sub_count)
  }

  /// Returns whether this subscriber currently holds at least one subscription.
  #[must_use]
  pub fn is_subscribed(&self) -> bool {
    self.subscription_count() > 0
  }

  /// Returns whether this subscriber was evicted because its push queue overflowed.
  #[must_use]
  pub fn is_overflowed(&self) -> bool {
    self.overflowed.get()
  }

  /// Returns the number of buffered push frames waiting to be flushed.
  #[must_use]
  pub fn queue_len(&self) -> usize {
    self.queue.borrow().len()
  }

  /// Returns the conservative encoded byte size of buffered push frames.
  #[must_use]
  pub fn queue_bytes(&self) -> usize {
    self.queue.borrow().bytes()
  }

  /// Updates the delivery prefix filter after a live credential refresh.
  pub fn update_prefix(&self, prefix: &[u8]) {
    if let Some(record) = self
      .hub
      .inner
      .state
      .borrow_mut()
      .subscribers
      .get_mut(&self.id)
    {
      record.prefix.clear();
      record.prefix.extend_from_slice(prefix);
    }
  }

  /// Validates and subscribes to all supplied exact channels as one unit.
  pub fn subscribe(
    &self,
    access: &Access,
    channels: &[&[u8]],
  ) -> CoreResult<Vec<PubSubFrame>, PubSubError> {
    self
      .hub
      .inner
      .state
      .borrow_mut()
      .subscribe(&self.hub.inner.limits, self.id, access, channels)
  }

  /// Unsubscribes from `channels`, or all exact channels when `channels` is empty.
  #[must_use]
  pub fn unsubscribe(&self, channels: &[&[u8]]) -> Vec<PubSubFrame> {
    self
      .hub
      .inner
      .state
      .borrow_mut()
      .unsubscribe(self.id, channels)
  }

  /// Validates and subscribes to all supplied glob patterns as one unit.
  pub fn psubscribe(
    &self,
    access: &Access,
    patterns: &[&[u8]],
  ) -> CoreResult<Vec<PubSubFrame>, PubSubError> {
    self
      .hub
      .inner
      .state
      .borrow_mut()
      .psubscribe(&self.hub.inner.limits, self.id, access, patterns)
  }

  /// Unsubscribes from `patterns`, or all patterns when `patterns` is empty.
  #[must_use]
  pub fn punsubscribe(&self, patterns: &[&[u8]]) -> Vec<PubSubFrame> {
    self
      .hub
      .inner
      .state
      .borrow_mut()
      .punsubscribe(self.id, patterns)
  }

  /// Pops the oldest buffered push frame without blocking.
  #[must_use]
  pub fn try_recv(&self) -> Option<PubSubFrame> {
    self.queue.borrow_mut().pop()
  }

  /// Encodes up to `max_frames` buffered push frames into `out`.
  ///
  /// Stops early before exceeding `max_bytes` once at least one frame has been
  /// written (or immediately if `out` already holds bytes and the next frame
  /// would overflow `max_bytes`).
  pub fn drain_into(
    &self,
    out: &mut LocalBufMut,
    version: RespVersion,
    max_frames: usize,
    max_bytes: usize,
  ) -> proto::Result<usize> {
    let mut written = 0_usize;
    let mut queue = self.queue.borrow_mut();
    while written < max_frames {
      let Some(front) = queue.front() else {
        break;
      };
      let frame_bytes = front.encoded_len(version);
      if !out.is_empty() && out.len().saturating_add(frame_bytes) > max_bytes {
        break;
      }
      let Some(frame) = queue.pop() else {
        break;
      };
      frame.encode_into(out, version)?;
      written += 1;
    }
    Ok(written)
  }

  /// Returns a future completing on the next queued push frame or eviction.
  pub fn notified(&self) -> Notified<'_> {
    self.signal.notified()
  }
}

impl Drop for SubHandle {
  fn drop(&mut self) {
    self.hub.drop_subscriber(self.id);
  }
}
