//! Public hub, client handle, and post-commit invalidation guard for tracking.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  fmt,
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_ddl::ValkeyDbHead;
use anydb_valkey_proto::{self as proto, RespVersion};
use hio_buf::LocalBufMut;
use hio_sync::{Notified, Notify};

use super::{
  frame::{TrackingFrame, TrackingInfo},
  parse::{CachingMode, ParsedTracking},
  queue::TrackingQueue,
  state::Inner,
};
use crate::{Access, Failure};

/// Resource-level isolation key for client identities and `REDIRECT` targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ResourceScope {
  pub org_id: u64,
  pub resource_id: u64,
}

impl ResourceScope {
  /// Builds a resource scope from raw tenant and resource identifiers.
  #[must_use]
  pub const fn new(org_id: u64, resource_id: u64) -> Self {
    Self {
      org_id,
      resource_id,
    }
  }

  /// Builds a resource scope from typed session identifiers.
  #[must_use]
  pub const fn from_ids(org: OrgId, resource: DatabaseId) -> Self {
    Self {
      org_id: org.get(),
      resource_id: resource.get(),
    }
  }
}

/// Logical database isolation key for tracked keys and invalidation dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct KeyScope {
  pub org_id: u64,
  pub org_gen: u64,
  pub space: u8,
  pub db_id: u64,
}

impl KeyScope {
  /// Builds a key scope from a physical `ValkeyDbHead`.
  #[must_use]
  pub const fn from_head(head: ValkeyDbHead) -> Self {
    Self {
      org_id: head.org_id.get(),
      org_gen: head.org_gen,
      space: head.space,
      db_id: head.db_id,
    }
  }
}

/// Bounded capacity settings for one worker-local [`TrackingHub`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrackingLimits {
  /// Maximum live client handles across all resources on this worker.
  pub max_clients_global: usize,
  /// Maximum live client handles inside one resource.
  pub max_clients_per_resource: usize,
  /// Maximum distinct tracked keys across all scopes on this worker.
  pub max_tracked_keys_global: usize,
  /// Maximum distinct tracked keys inside one key scope.
  pub max_tracked_keys_per_scope: usize,
  /// Maximum tracked keys held by one client in normal mode.
  pub max_keys_per_client: usize,
  /// Maximum broadcast prefixes accepted from one client.
  pub max_prefixes_per_client: usize,
  /// Maximum queued invalidation push frames buffered for one client.
  pub max_queue_msgs: usize,
  /// Maximum queued invalidation push bytes buffered for one client.
  pub max_queue_bytes: usize,
}

impl Default for TrackingLimits {
  fn default() -> Self {
    Self {
      max_clients_global: 4096,
      max_clients_per_resource: 1024,
      max_tracked_keys_global: 100_000,
      max_tracked_keys_per_scope: 16_384,
      max_keys_per_client: 4096,
      max_prefixes_per_client: 64,
      max_queue_msgs: 1024,
      max_queue_bytes: 4 * 1024 * 1024,
    }
  }
}

/// Error returned by tracking parsing, registration, and command execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrackingError {
  Syntax,
  Denied,
  LimitExceeded,
  ClientClosed,
  IdExhausted,
  InvalidClientId,
  ClientIdConflict,
  CachingArg,
  CachingMode,
  RedirectInt,
  RedirectMissing,
  PrefixRequiresBcast,
  BcastIncompatible,
  OptinAndOptout,
  PrefixOverlap {
    incoming: Vec<u8>,
    existing: Vec<u8>,
  },
}

fn push_sanitized(out: &mut Vec<u8>, raw: &[u8]) {
  for &byte in raw {
    if byte == b'\r' || byte == b'\n' {
      out.push(b' ');
    } else {
      out.push(byte);
    }
  }
}

impl TrackingError {
  /// Returns the static Valkey wire error message when no dynamic prefix is involved.
  #[must_use]
  pub const fn wire_message(&self) -> &'static str {
    match self {
      Self::Syntax => "ERR syntax error",
      Self::Denied => "NOPERM access denied",
      Self::LimitExceeded => "ERR tracking limit exceeded",
      Self::ClientClosed => "ERR client tracking handle closed",
      Self::IdExhausted => "ERR internal client id exhausted",
      Self::InvalidClientId => "ERR invalid client id",
      Self::ClientIdConflict => "ERR client id already registered",
      Self::CachingArg => "ERR Argument must be 'YES' or 'NO'",
      Self::CachingMode => {
        "ERR CLIENT CACHING can be called only when the client is in tracking mode with OPTIN or OPTOUT mode enabled"
      }
      Self::RedirectInt => "ERR value is not an integer or out of range",
      Self::RedirectMissing => "ERR The client ID you want redirect to does not exist",
      Self::PrefixRequiresBcast => "ERR PREFIX option requires BCAST mode to be enabled",
      Self::BcastIncompatible => "ERR OPTIN and OPTOUT are not compatible with BCAST",
      Self::OptinAndOptout => "ERR You can't specify both OPTIN and OPTOUT",
      Self::PrefixOverlap { .. } => {
        "ERR Prefix overlaps with an existing prefix. Prefixes for a single client must not overlap."
      }
    }
  }

  /// Formats the exact Valkey 9.2.2 wire error body, including overlapping prefixes.
  #[must_use]
  pub fn to_wire_bytes(&self) -> Vec<u8> {
    match self {
      Self::PrefixOverlap { incoming, existing } => {
        let mut out = Vec::with_capacity(incoming.len() + existing.len() + 96);
        out.extend_from_slice(b"ERR Prefix '");
        push_sanitized(&mut out, incoming);
        out.extend_from_slice(b"' overlaps with an existing prefix '");
        push_sanitized(&mut out, existing);
        out.extend_from_slice(b"'. Prefixes for a single client must not overlap.");
        out
      }
      other => other.wire_message().as_bytes().to_vec(),
    }
  }
}

impl fmt::Display for TrackingError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::PrefixOverlap { .. } => {
        let wire = self.to_wire_bytes();
        let text = String::from_utf8_lossy(&wire);
        f.write_str(&text)
      }
      other => f.write_str(other.wire_message()),
    }
  }
}

impl Error for TrackingError {}

impl From<TrackingError> for Failure {
  fn from(err: TrackingError) -> Self {
    Self::Command(err.wire_message())
  }
}

/// Summary of one read registration attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordOutcome {
  /// Tracking is disabled, broadcast-only, broken-redirect, or denied for the read.
  Skipped,
  /// Newly inserted key-tracking entries for this call.
  Recorded(usize),
  /// Per-client key limit was hit; the client's tracked set was invalidated as a whole.
  ClientOverflow,
  /// Scope or global key limit was hit; the affected scope was invalidated as a whole.
  ScopeOverflow,
}

/// Summary of one invalidation dispatch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InvalidateOutcome {
  /// Destination clients queued (or marked overflowed) for invalidation.
  pub clients_notified: usize,
  /// Destinations whose queue collapsed into a full-cache invalidation sentinel.
  pub coalesced_all: usize,
  /// Destinations whose queue budget could not hold even the sentinel frame.
  pub queue_overflowed: usize,
}

impl InvalidateOutcome {
  pub(super) fn merge(&mut self, other: Self) {
    self.clients_notified = self.clients_notified.saturating_add(other.clients_notified);
    self.coalesced_all = self.coalesced_all.saturating_add(other.coalesced_all);
    self.queue_overflowed = self.queue_overflowed.saturating_add(other.queue_overflowed);
  }
}

/// Live cardinality snapshot used for observability and leak checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrackingStats {
  pub clients: usize,
  pub active_tracking: usize,
  pub resources: usize,
  pub scopes: usize,
  pub tracked_keys: usize,
  pub bcast_scopes: usize,
  pub bcast_clients: usize,
}

fn wake_all(signals: Vec<Rc<Notify>>) {
  for signal in signals {
    signal.notify_one();
  }
}

/// Single-core, cloneable handle to the worker-local client tracking registry.
#[derive(Clone)]
pub struct TrackingHub {
  inner: Rc<RefCell<Inner>>,
  active_trackers: Rc<Cell<usize>>,
}

impl Default for TrackingHub {
  fn default() -> Self {
    Self::new(TrackingLimits::default())
  }
}

impl TrackingHub {
  /// Creates a new empty hub enforcing `limits`.
  #[must_use]
  pub fn new(limits: TrackingLimits) -> Self {
    let active_trackers = Rc::new(Cell::new(0));
    let inner = Rc::new(RefCell::new(Inner::new(
      limits,
      Rc::clone(&active_trackers),
    )));
    Self {
      inner,
      active_trackers,
    }
  }

  /// Fast-path check returning `false` when no client has tracking enabled.
  #[inline]
  #[must_use]
  pub fn has_active_trackers(&self) -> bool {
    self.active_trackers.get() != 0
  }

  /// Registers a new client connection scoped to `(resource, scope)`.
  pub fn register(
    &self,
    resource: ResourceScope,
    scope: KeyScope,
    access: &Access,
  ) -> CoreResult<TrackingHandle, TrackingError> {
    let (id, queue, signal, overflowed) =
      self.inner.borrow_mut().register(resource, scope, access)?;
    Ok(TrackingHandle {
      hub: self.clone(),
      id,
      resource,
      scope: Cell::new(scope),
      queue,
      signal,
      overflowed,
    })
  }

  /// Registers a new client connection using an externally allocated positive
  /// `client_id` (for example, shared with `CLIENT ID`).
  pub fn register_with_id(
    &self,
    client_id: u64,
    resource: ResourceScope,
    scope: KeyScope,
    access: &Access,
  ) -> CoreResult<TrackingHandle, TrackingError> {
    let (id, queue, signal, overflowed) = self
      .inner
      .borrow_mut()
      .register_with_id(client_id, resource, scope, access)?;
    Ok(TrackingHandle {
      hub: self.clone(),
      id,
      resource,
      scope: Cell::new(scope),
      queue,
      signal,
      overflowed,
    })
  }

  /// Starts a post-commit invalidation guard for one write batch.
  #[must_use]
  pub fn begin_commit(&self, scope: KeyScope, origin_client_id: Option<u64>) -> CommitInvalidator {
    let active = self.has_active_trackers();
    CommitInvalidator {
      hub: self.clone(),
      scope,
      origin_client_id,
      active,
      flush_scope: false,
      keys: Vec::new(),
    }
  }

  /// Invalidates `keys` inside `scope` after a local transaction commits.
  pub fn invalidate_keys(
    &self,
    scope: &KeyScope,
    keys: &[&[u8]],
    origin_client_id: Option<u64>,
  ) -> InvalidateOutcome {
    if !self.has_active_trackers() || keys.is_empty() {
      return InvalidateOutcome::default();
    }
    let (outcome, to_wake) = self
      .inner
      .borrow_mut()
      .invalidate_keys(scope, keys, origin_client_id);
    wake_all(to_wake);
    outcome
  }

  /// Invalidates `keys` inside `scope` originating from another node or replication.
  ///
  /// Passing `origin_client_id = None` ensures clients with `NOLOOP` still receive
  /// the invalidation.
  pub fn invalidate_keys_external(&self, scope: &KeyScope, keys: &[&[u8]]) -> InvalidateOutcome {
    self.invalidate_keys(scope, keys, None)
  }

  /// Invalidates every tracked and broadcast client in `scope` (e.g., `FLUSHDB`
  /// or cross-node scope invalidation).
  pub fn invalidate_scope(&self, scope: &KeyScope) -> InvalidateOutcome {
    if !self.has_active_trackers() {
      return InvalidateOutcome::default();
    }
    let (outcome, to_wake) = self.inner.borrow_mut().invalidate_scope(scope);
    wake_all(to_wake);
    outcome
  }

  /// Invalidates every active tracking client belonging to `resource`
  /// (e.g., `FLUSHALL` or cross-node resource invalidation).
  pub fn invalidate_resource(&self, resource: &ResourceScope) -> InvalidateOutcome {
    if !self.has_active_trackers() {
      return InvalidateOutcome::default();
    }
    let (outcome, to_wake) = self.inner.borrow_mut().invalidate_resource(resource);
    wake_all(to_wake);
    outcome
  }

  /// Returns a live cardinality snapshot of the hub.
  #[must_use]
  pub fn stats(&self) -> TrackingStats {
    self.inner.borrow().stats()
  }

  fn unregister(&self, client_id: u64) {
    let to_wake = self.inner.borrow_mut().unregister(client_id);
    wake_all(to_wake);
  }
}

/// RAII handle owning one client's tracking identity and push queue.
///
/// Dropping the handle removes all tracked keys, broadcast subscriptions, and
/// redirect links, and marks any clients redirecting to this handle as
/// `broken_redirect` with a full-cache invalidation push.
pub struct TrackingHandle {
  hub: TrackingHub,
  id: u64,
  resource: ResourceScope,
  scope: Cell<KeyScope>,
  queue: Rc<RefCell<TrackingQueue>>,
  signal: Rc<Notify>,
  overflowed: Rc<Cell<bool>>,
}

impl TrackingHandle {
  /// Returns the resource-unique positive client id of this connection.
  #[inline]
  #[must_use]
  pub const fn client_id(&self) -> u64 {
    self.id
  }

  /// Returns the resource scope owning this client.
  #[inline]
  #[must_use]
  pub const fn resource(&self) -> ResourceScope {
    self.resource
  }

  /// Returns the active logical key scope of this client.
  #[inline]
  #[must_use]
  pub fn scope(&self) -> KeyScope {
    self.scope.get()
  }

  /// Starts a commit-deferred invalidation collector for this client's scope.
  #[must_use]
  pub(crate) fn begin_commit(&self) -> CommitInvalidator {
    self.hub.begin_commit(self.scope(), Some(self.id))
  }

  /// Moves this client (and any active `BCAST` registration) to `next_scope`.
  pub fn update_scope(&self, next_scope: KeyScope) {
    self.scope.set(next_scope);
    self
      .hub
      .inner
      .borrow_mut()
      .update_scope(self.id, next_scope);
  }

  /// Updates the client's cached `Access` grant after credential refresh.
  pub fn update_access(&self, access: &Access) -> InvalidateOutcome {
    let (to_wake, outcome) = self.hub.inner.borrow_mut().update_access(self.id, access);
    wake_all(to_wake);
    outcome
  }

  /// Applies a parsed `CLIENT TRACKING` configuration atomically.
  pub fn apply_tracking(&self, parsed: ParsedTracking) -> CoreResult<(), TrackingError> {
    self.hub.inner.borrow_mut().apply_tracking(self.id, parsed)
  }

  /// Disables tracking and clears all tracked state for this client.
  pub fn disable_tracking(&self) {
    self.hub.inner.borrow_mut().disable_tracking(self.id);
  }

  /// Resets tracking state while keeping this client handle registered.
  pub fn reset(&self) {
    self.disable_tracking();
  }

  /// Sets the one-shot `CLIENT CACHING (YES | NO)` flag for the next command.
  pub fn set_caching(&self, mode: CachingMode) -> CoreResult<(), TrackingError> {
    self.hub.inner.borrow_mut().set_caching(self.id, mode)
  }

  /// Clears any pending one-shot `CLIENT CACHING` flag for non-read commands.
  pub fn consume_caching_flag(&self) {
    if self.hub.has_active_trackers() {
      self.hub.inner.borrow_mut().consume_caching_flag(self.id);
    }
  }

  /// Consumes the one-shot caching flag and reports whether the current read
  /// command should register its keys for invalidation.
  #[must_use]
  pub fn begin_read_cmd(&self) -> bool {
    if !self.hub.has_active_trackers() {
      return false;
    }
    self.hub.inner.borrow_mut().begin_read_cmd(self.id)
  }

  /// Registers one read key in `scope` when normal tracking is active.
  pub fn record_read_key(&self, scope: &KeyScope, key: &[u8]) -> RecordOutcome {
    self.record_read_keys(scope, &[key])
  }

  /// Registers multiple read keys in `scope` when normal tracking is active.
  pub fn record_read_keys(&self, scope: &KeyScope, keys: &[&[u8]]) -> RecordOutcome {
    if !self.hub.has_active_trackers() || keys.is_empty() {
      return RecordOutcome::Skipped;
    }
    let (outcome, to_wake) = self
      .hub
      .inner
      .borrow_mut()
      .record_read_keys(self.id, *scope, keys);
    wake_all(to_wake);
    outcome
  }

  /// Returns the `CLIENT GETREDIR` integer (`-1` off, `0` no redirect, `>0` id).
  #[must_use]
  pub fn get_redir(&self) -> i64 {
    self.hub.inner.borrow().get_redir(self.id)
  }

  /// Returns a snapshot suitable for `CLIENT TRACKINGINFO`.
  #[must_use]
  pub fn tracking_info(&self) -> TrackingInfo {
    self.hub.inner.borrow().tracking_info(self.id)
  }

  /// Returns the number of queued push frames waiting to be drained.
  #[must_use]
  pub fn pending_len(&self) -> usize {
    self.queue.borrow().len()
  }

  pub(super) fn can_read(&self) -> bool {
    self
      .hub
      .inner
      .borrow()
      .clients
      .get(&self.id)
      .is_some_and(|entry| entry.access_read)
  }

  pub(super) fn max_prefixes(&self) -> usize {
    self.hub.inner.borrow().limits.max_prefixes_per_client
  }

  /// Returns `true` when the queue has already coalesced to a full invalidation.
  #[must_use]
  pub fn is_all_invalidated(&self) -> bool {
    self.queue.borrow().is_all_invalidated()
  }

  /// Returns `true` if the push queue could not fit even the `All` sentinel.
  #[must_use]
  pub fn is_overflowed(&self) -> bool {
    self.overflowed.get()
  }

  /// Clears and returns the overflow flag.
  pub fn take_overflowed(&self) -> bool {
    let was = self.overflowed.get();
    self.overflowed.set(false);
    self.queue.borrow_mut().take_overflowed() || was
  }

  /// Pops the oldest pending invalidation frame, if any.
  pub fn pop_frame(&self) -> Option<TrackingFrame> {
    self.queue.borrow_mut().pop()
  }

  /// Encodes all pending invalidation frames into `out`, returning the count written.
  ///
  /// If an overflow prevented queuing the `All` sentinel, emits a single
  /// `TrackingFrame::All` directly into `out`.
  pub fn drain_into(&self, out: &mut LocalBufMut, version: RespVersion) -> proto::Result<usize> {
    let mut written = 0_usize;
    let start = out.len();
    let is_overflowed = self.overflowed.get() || self.queue.borrow().is_overflowed();
    if is_overflowed {
      if let Err(err) = TrackingFrame::All.encode_into(out, version) {
        out.truncate(start);
        return Err(err);
      }
      self.overflowed.set(false);
      self.queue.borrow_mut().clear();
      return Ok(1);
    }
    while let Some(frame) = self.pop_frame() {
      if let Err(err) = frame.encode_into(out, version) {
        out.truncate(start);
        return Err(err);
      }
      written += 1;
    }
    Ok(written)
  }

  /// Waits until a push frame or overflow notification is queued.
  pub fn notified(&self) -> Notified<'_> {
    self.signal.notified()
  }
}

impl Drop for TrackingHandle {
  fn drop(&mut self) {
    self.hub.unregister(self.id);
  }
}

/// Post-commit invalidation guard bound to one write transaction.
///
/// Mutated keys collected during command execution are dispatched only when
/// [`CommitInvalidator::commit`] is called. Dropping the guard on rollback or
/// error emits zero invalidations.
pub struct CommitInvalidator {
  hub: TrackingHub,
  scope: KeyScope,
  origin_client_id: Option<u64>,
  active: bool,
  flush_scope: bool,
  keys: Vec<Vec<u8>>,
}

impl CommitInvalidator {
  /// Returns `true` when tracking was active when this write batch started.
  #[inline]
  #[must_use]
  pub const fn is_active(&self) -> bool {
    self.active
  }

  /// Records one mutated key for post-commit invalidation.
  ///
  /// No-op with zero allocations when tracking is disabled.
  #[inline]
  pub fn record_key(&mut self, key: &[u8]) {
    if !self.active || self.flush_scope {
      return;
    }
    self.keys.push(key.to_vec());
  }

  /// Marks the whole key scope for full invalidation on commit (e.g. `FLUSHDB`).
  #[inline]
  pub fn record_flush_scope(&mut self) {
    if !self.active {
      return;
    }
    self.flush_scope = true;
    self.keys.clear();
  }

  /// Dispatches all collected invalidations after the storage transaction commits.
  pub fn commit(self) -> InvalidateOutcome {
    if !self.active {
      return InvalidateOutcome::default();
    }
    if self.flush_scope {
      return self.hub.invalidate_scope(&self.scope);
    }
    if self.keys.is_empty() {
      return InvalidateOutcome::default();
    }
    let refs: Vec<&[u8]> = self.keys.iter().map(Vec::as_slice).collect();
    self
      .hub
      .invalidate_keys(&self.scope, &refs, self.origin_client_id)
  }

  /// Discards all collected invalidations on rollback (identical to dropping `self`).
  #[inline]
  pub fn rollback(self) {}
}
