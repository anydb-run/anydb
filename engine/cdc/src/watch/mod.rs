//! Key and prefix change hooks for metadata invalidation and blocked consumers.
//!
//! The watcher reuses `hio::mesh` primitives instead of a second channel layer:
//! [`MpscInbox`] carries submits from external producers, [`MeshSpscMatrix`]
//! routes one [`WatchEvent`] to each subscribed worker core, and
//! [`CoreWakeGate`] wakes exactly the cores that received an event.
//!
//! Exact-key subscriptions are indexed by key, prefix subscriptions live in a
//! small separate list, and both are removed in O(1) through slot indices.
//! Publication uses one preallocated per-core kind mask, so a hot write path
//! allocates nothing until a partial enqueue really has to be retried.
//!
//! Control-plane metadata invalidation travels as a compact [`Copy`]
//! [`InvalidationKey`] instead of a key byte vector, so one `SysMeta` change can
//! cross every worker core without cloning any `Vec<u8>`.

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, Tso};
use hio::RemoteWake;
use hio_mesh::{CoreEndpoint, CoreWakeGate};

use crate::Result;

mod deliver;
mod router;

pub use router::{ChangeWatcher, WatchRouter};

/// Upper bound of the ordered retry queue kept by one router.
pub const DEFAULT_PENDING_CAP: usize = 1024;

/// Consumer class a watch was registered for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum WatchKind {
  /// `<prefix>_sys` control-plane metadata invalidation.
  SysMeta = 0,
  /// Valkey `BLPOP`/`BRPOP`/`BLMOVE` waiter.
  BlockingList = 1,
  /// Valkey `XREAD BLOCK` consumer.
  StreamRead = 2,
  /// Any other key or prefix observer.
  Generic = 3,
}

impl WatchKind {
  /// One-bit mask of this kind inside the per-core dedup word.
  #[inline]
  const fn bit(self) -> u8 {
    1 << self as u8
  }
}

/// Compact control-plane metadata invalidation.
///
/// Every variant carries only [`Copy`] base identifiers, so a metadata change
/// can be broadcast to each worker core by value with no allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InvalidationKey {
  /// Every cached metadata entry is stale.
  All,
  /// One table descriptor changed.
  Table {
    /// Owning tenant.
    tenant_id: TenantId,
    /// Owning database.
    db_id: DatabaseId,
    /// Owning schema.
    schema_id: SchemaId,
    /// Changed table.
    table_id: TableId,
  },
  /// One database and every object below it changed.
  Database {
    /// Owning tenant.
    tenant_id: TenantId,
    /// Changed database.
    db_id: DatabaseId,
  },
  /// One schema and every object below it changed.
  Schema {
    /// Owning tenant.
    tenant_id: TenantId,
    /// Owning database.
    db_id: DatabaseId,
    /// Changed schema.
    schema_id: SchemaId,
  },
  /// Every object of one tenant changed.
  Tenant {
    /// Changed tenant.
    tenant_id: TenantId,
  },
  /// One auto-increment sequence watermark changed.
  AutoId {
    /// Owning tenant.
    tenant_id: TenantId,
    /// Owning database.
    db_id: DatabaseId,
    /// Changed sequence.
    seq_id: u64,
  },
  /// One partition descriptor changed.
  Partition {
    /// Owning tenant.
    tenant_id: TenantId,
    /// Owning database.
    db_id: DatabaseId,
    /// Changed table.
    table_id: TableId,
  },
}

/// Payload routed to one subscribed core.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchPayload {
  /// One exact logical key changed.
  Key(Vec<u8>),
  /// One control-plane metadata object is stale.
  Invalidation(InvalidationKey),
}

impl WatchPayload {
  /// Logical key of a key change, or `None` for a metadata invalidation.
  #[inline]
  #[must_use]
  pub fn key(&self) -> Option<&[u8]> {
    match self {
      Self::Key(key) => Some(key),
      Self::Invalidation(_) => None,
    }
  }

  /// Invalidation carried by this payload, or `None` for a key change.
  #[inline]
  #[must_use]
  pub const fn invalidation(&self) -> Option<InvalidationKey> {
    match self {
      Self::Key(_) => None,
      Self::Invalidation(key) => Some(*key),
    }
  }
}

/// Exact key or prefix watched by one subscriber.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WatchScope {
  /// One exact logical key.
  Key(Vec<u8>),
  /// Every logical key starting with the prefix.
  Prefix(Vec<u8>),
}

impl WatchScope {
  /// Watches one exact key.
  #[must_use]
  pub fn key(key: impl Into<Vec<u8>>) -> Self {
    Self::Key(key.into())
  }

  /// Watches every key under one prefix.
  #[must_use]
  pub fn prefix(prefix: impl Into<Vec<u8>>) -> Self {
    Self::Prefix(prefix.into())
  }

  /// Whether `key` falls inside this scope.
  #[must_use]
  pub fn matches(&self, key: &[u8]) -> bool {
    match self {
      Self::Key(exact) => exact.as_slice() == key,
      Self::Prefix(prefix) => key.starts_with(prefix),
    }
  }
}

/// One delivered change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchEvent {
  /// Changed key or metadata invalidation.
  pub payload: WatchPayload,
  /// Safe watermark when the change was published.
  pub resolved_ts: Tso,
  /// Consumer class of the matched subscription.
  pub kind: WatchKind,
}

impl WatchEvent {
  /// Logical key that changed, or `None` for a metadata invalidation.
  #[inline]
  #[must_use]
  pub fn key(&self) -> Option<&[u8]> {
    self.payload.key()
  }

  /// Metadata invalidation carried by this event, if any.
  #[inline]
  #[must_use]
  pub const fn invalidation(&self) -> Option<InvalidationKey> {
    self.payload.invalidation()
  }
}

/// Change submitted by an external producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchSourceEvent {
  /// Logical key that changed.
  pub key: Vec<u8>,
  /// Safe watermark of the publishing batch.
  pub resolved_ts: Tso,
}

/// One registration handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WatchId(u64);

impl WatchId {
  /// Raw identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0
  }
}

/// Outcome of publishing or pumping one change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WatchReport {
  /// Subscriptions whose scope matched the key.
  pub matched_sub_cnt: usize,
  /// Distinct worker cores that received at least one event.
  pub queued_core_cnt: usize,
  /// Worker cores whose wake gate accepted the notification.
  pub woken_core_cnt: usize,
}

impl WatchReport {
  /// Folds another report into this one.
  fn merge(&mut self, other: Self) {
    self.matched_sub_cnt += other.matched_sub_cnt;
    self.queued_core_cnt += other.queued_core_cnt;
    self.woken_core_cnt += other.woken_core_cnt;
  }
}

/// One registered subscription.
#[derive(Debug)]
struct WatchSub {
  core: usize,
  scope: WatchScope,
  kind: WatchKind,
}

/// One worker-core receive endpoint produced by [`ChangeWatcher::split`].
pub struct WatchWorker<'a, W: RemoteWake> {
  core: usize,
  origin_core: usize,
  endpoint: CoreEndpoint<'a, WatchEvent>,
  gate: &'a CoreWakeGate<W>,
}

impl<W: RemoteWake> WatchWorker<'_, W> {
  /// Worker core index.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }

  /// Drains up to `max` events delivered to this core in O(1).
  ///
  /// # Errors
  ///
  /// Forwards the mesh range failure.
  pub fn drain(&self, out_li: &mut Vec<WatchEvent>, max: usize) -> Result<usize> {
    Ok(self.endpoint.pop_batch(self.origin_core, out_li, max)?)
  }

  /// Whether this core has a queued event.
  ///
  /// # Errors
  ///
  /// Forwards the mesh range failure.
  pub fn has_pending(&self) -> Result<bool> {
    Ok(self.endpoint.has_pending()?)
  }

  /// Raw wake state of this core.
  #[inline]
  pub fn wake_state(&self) -> u8 {
    self.gate.state()
  }

  /// Arms this core for sleep and rechecks its queue under the wake barrier.
  #[inline]
  pub fn prepare_sleep(&self) -> bool {
    // Only a definitive "no event" lets the core park; a range failure keeps it
    // running so the next drain observes the real state.
    self
      .gate
      .prepare_sleep(|| !matches!(self.endpoint.has_pending(), Ok(false)))
  }

  /// Restores the running state after this core wakes.
  #[inline]
  pub fn finish_sleep(&self) {
    self.gate.finish_sleep();
  }
}

/// Router and worker endpoints produced by [`ChangeWatcher::split`].
pub type WatchSplit<'a, W> = (WatchRouter<'a, W>, Vec<WatchWorker<'a, W>>);
