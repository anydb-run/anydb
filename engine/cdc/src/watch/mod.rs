//! Key and prefix change hooks for metadata invalidation and blocked consumers.
//!
//! The watcher hands every worker core an owned bounded receiver, so a router
//! and its workers can be split before the pinned cores start and then moved to
//! their own threads. The receiver is a shared multi-consumer handle: several
//! coroutines on one core may wait at once, and each event goes to exactly one
//! waiter instead of a transient `None` closing the stream for the others. The
//! publish path stays ordered: a partially delivered event keeps its unfinished
//! targets and unwoken cores and is retried before the intake queue, so a full
//! ring on one worker never loses the wake of a worker that already accepted the
//! event.
//!
//! Exact-key subscriptions are indexed by key, prefix subscriptions live in a
//! small separate list, and both are removed in O(1) through slot indices.
//! Metadata invalidations walk a dedicated `SysMeta` index, so a keyspace with
//! thousands of Valkey blocking-read waiters never scans them on a DDL.
//! Publication uses one preallocated per-core kind mask, so a hot write path
//! allocates nothing until a partial enqueue really has to be retried. The
//! receiver can probe `is_empty` without consuming, so no lookahead slot is
//! needed.
//!
//! Control-plane metadata invalidation travels as a compact [`Copy`]
//! [`InvalidationKey`] instead of a key byte vector, so one `SysMeta` change can
//! cross every worker core without cloning any `Vec<u8>`. A worker ring that
//! stays full accumulates a bounded ordered mark and receives it as soon as the
//! ring recovers, so a slow core never drops an invalidation while a metadata
//! burst can only grow one mark up to a fixed cap before it coalesces.

use core::{cell::Cell, marker::PhantomData, result::Result as CoreResult};

use anydb_base::{DatabaseId, OrgId, SchemaId, TableId, Tso};
use anydb_spi_type::EngineId;
use hio_chan::{MAsyncRx, MAsyncTx, RecvErr, mpmc};

mod deliver;
mod intake;
mod router;
mod state;
mod watcher;

pub use intake::WatchProducer;
pub use router::WatchRouter;
pub use watcher::ChangeWatcher;

/// Upper bound of the ordered retry queue kept by one router.
pub const DEFAULT_PENDING_CAP: usize = 1024;
/// Upper bound of pending key payload bytes kept by one router.
pub const DEFAULT_PENDING_BYTE_CAP: usize = 4 * 1024 * 1024;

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
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Owning schema.
    schema_id: SchemaId,
    /// Changed table.
    table_id: TableId,
    /// Catalog epoch of the committed descriptor; zero when unknown.
    new_epoch: u64,
  },
  /// One database and every object below it changed.
  Database {
    /// Owning org.
    org_id: OrgId,
    /// Changed database.
    db_id: DatabaseId,
  },
  /// One database row was deleted (`DROP DATABASE`), so its cached auto-id windows must drop too.
  DatabaseDropped {
    /// Owning org.
    org_id: OrgId,
    /// Dropped database.
    db_id: DatabaseId,
  },
  /// One schema and every object below it changed.
  Schema {
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Changed schema.
    schema_id: SchemaId,
  },
  /// Every object of one org changed.
  Org {
    /// Changed org.
    org_id: OrgId,
  },
  /// Close sessions admitted before organization access was revoked.
  OrgRevoked {
    /// Organization that lost access.
    org_id: OrgId,
    /// Engine whose access was revoked.
    engine: EngineId,
  },
  /// One routing-name index row of the org control plane changed.
  OrgName {
    /// Stable hash of the changed routing name.
    name_hash: u64,
  },
  /// One auto-increment sequence watermark changed.
  AutoId {
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Auto-id domain tag.
    kind: u8,
    /// Primary object identifier inside the domain (64-bit).
    object_id: u64,
    /// Sub-object identifier inside the object.
    sub_id: u64,
    /// Committed durable watermark (`SYS_AUTOID` 8-byte big-endian value), when present.
    watermark: Option<i64>,
  },
  /// One partition descriptor changed.
  Partition {
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Changed table.
    table_id: TableId,
  },
  /// One advisory-lock lease row was released on some node.
  ///
  /// The payload carries no identity: every core only needs to re-check its
  /// blocking waiters, never to invalidate a cached descriptor.
  Advisory,
  /// One `SYS_STATS` row changed for a physical table.
  Stats {
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Physical table identifier encoded in `SYS_STATS`.
    phys_table_id: i64,
  },
  /// One table-lock guard or holder row changed inside `SYS_ADVISORY_LOCK`.
  TableLock {
    /// Owning org.
    org_id: OrgId,
    /// Owning database.
    db_id: DatabaseId,
    /// Logical table identifier.
    table_id: u64,
    /// Exact active mode mask from the guard row, or `None` when a holder row
    /// changed without a decoded guard value (forces durable verification).
    guard_mask: Option<u16>,
  },
  /// One `SYS_NODE_LEASE` row changed; wakes cross-core DDL convergence barriers.
  NodeLease,
}

impl InvalidationKey {
  /// Organization whose cache interest gates delivery of this invalidation.
  ///
  /// Control-plane keys without an organization identity are node-wide and
  /// must reach every worker core.
  #[inline]
  pub const fn routing_org_id(self) -> Option<OrgId> {
    match self {
      Self::Table { org_id, .. }
      | Self::Database { org_id, .. }
      | Self::DatabaseDropped { org_id, .. }
      | Self::Schema { org_id, .. }
      | Self::Org { org_id }
      | Self::AutoId { org_id, .. }
      | Self::Partition { org_id, .. }
      | Self::Stats { org_id, .. }
      | Self::TableLock { org_id, .. } => Some(org_id),
      // `OrgRevoked` is a non-droppable security fence and must reach every core.
      Self::All
      | Self::OrgRevoked { .. }
      | Self::OrgName { .. }
      | Self::Advisory
      | Self::NodeLease => None,
    }
  }

  /// Whether this key revokes organization access for one engine.
  #[inline]
  pub(crate) const fn is_org_revoked(self) -> bool {
    matches!(self, Self::OrgRevoked { .. })
  }

  /// Org and database that own this invalidation, when it has one.
  ///
  /// Only database-scoped keys report a bucket. An org, name, advisory or
  /// global fence has no database below it, so a bounded retry mark cannot
  /// coalesce it any finer than [`Self::All`].
  #[inline]
  pub(crate) const fn db_bucket(self) -> Option<(OrgId, DatabaseId)> {
    match self {
      Self::Table { org_id, db_id, .. }
      | Self::Database { org_id, db_id }
      | Self::DatabaseDropped { org_id, db_id }
      | Self::Schema { org_id, db_id, .. }
      | Self::AutoId { org_id, db_id, .. }
      | Self::Partition { org_id, db_id, .. }
      | Self::Stats { org_id, db_id, .. }
      | Self::TableLock { org_id, db_id, .. } => Some((org_id, db_id)),
      Self::All
      | Self::Org { .. }
      | Self::OrgRevoked { .. }
      | Self::OrgName { .. }
      | Self::Advisory
      | Self::NodeLease => None,
    }
  }

  /// Stable identity used to deduplicate a deferred invalidation mark.
  ///
  /// Every auto-id allocation advances the watermark, but all updates of one
  /// auto-id object invalidate the same cached entry. Ignoring the watermark
  /// here lets repeated updates merge while the retained message keeps the
  /// newest watermark for delivery.
  #[inline]
  pub(crate) const fn dirty_identity(self) -> Self {
    match self {
      Self::AutoId {
        org_id,
        db_id,
        kind,
        object_id,
        sub_id,
        ..
      } => Self::AutoId {
        org_id,
        db_id,
        kind,
        object_id,
        sub_id,
        watermark: None,
      },
      Self::TableLock {
        org_id,
        db_id,
        table_id,
        ..
      } => Self::TableLock {
        org_id,
        db_id,
        table_id,
        guard_mask: None,
      },
      other => other,
    }
  }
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

/// Send half of one worker ring. The router is the only producer.
pub(super) type WatchTx = MAsyncTx<mpmc::Ring<WatchEvent>>;

/// Receive half of one worker ring.
///
/// The multi-consumer flavor lets several coroutines wait on the same core at
/// once; the queue hands each event to exactly one of them.
pub(super) type WatchRx = MAsyncRx<mpmc::Ring<WatchEvent>>;

/// Bounded receive endpoint of one worker core produced by [`ChangeWatcher::split`].
///
/// The endpoint owns the shared receive half of one ring, so a topology
/// launcher can hand one endpoint to each pinned core before it starts running.
/// Waiting and peeking borrow the end without moving it, so a second concurrent
/// waiter waits for the next event instead of observing a transient `None` and
/// mistaking it for a closed watcher.
pub struct WatchWorker {
  core: usize,
  origin_core: usize,
  rx: WatchRx,
  /// Keeps the endpoint `!Sync`: it belongs to one pinned core even when
  /// several coroutines on that core wait on it.
  _no_sync: PhantomData<Cell<()>>,
}

impl WatchWorker {
  /// Worker core index.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }

  /// Origin core that published to this worker.
  #[inline]
  pub const fn origin_core(&self) -> usize {
    self.origin_core
  }

  /// Receives one event.
  ///
  /// # Errors
  ///
  /// Returns [`RecvErr`] only once the router dropped every sender and the
  /// ring is drained; concurrent waiters keep waiting for their own event.
  pub async fn recv(&self) -> CoreResult<WatchEvent, RecvErr> {
    self.rx.recv().await
  }

  /// Drains up to `max` events delivered to this core and returns how many
  /// events the local ring held.
  pub fn drain(&self, out_li: &mut Vec<WatchEvent>, max: usize) -> usize {
    self.rx.try_recv_batch(out_li, max)
  }

  /// Whether this core has a queued event.
  #[inline]
  pub fn has_pending(&self) -> bool {
    !self.rx.is_empty()
  }
}

/// Router and worker endpoints produced by [`ChangeWatcher::split`].
pub type WatchSplit<W> = (WatchRouter<W>, Vec<WatchWorker>);
