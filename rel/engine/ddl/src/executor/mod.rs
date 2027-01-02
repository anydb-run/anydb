//! Online DDL executor.
//!
//! `TRUNCATE` and `DROP` swap or detach catalog state in one catalog
//! transaction and only enqueue the orphaned ranges, so their cost is `O(1)`
//! in table size. Every catalog mutation also advances `SYS_SCHEMA_VER` and
//! appends a `SYS_SCHEMA_DIFF`, then waits until every live `SYS_NODE_LEASE`
//! reports the new version (or the lease expires), which is the F1 online DDL
//! convergence barrier. A user statement fences its commit through the
//! zero-RPC [`anydb_catalog::SchemaValidator`].

use core::cell::RefCell;
use std::collections::BTreeMap;

use anydb_autoid::{AutoIdCfg, KvAutoIdStore, SysIdAllocator};
use anydb_base::{DatabaseId, LeaseOwnerId, MetaUsageCtx, OrgId, TimeoutBudget};
use anydb_catalog::NodeLeaseWatch;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hio_sync::{WatchTx, watch};
use wsieve::WSieve;

use crate::{
  error::Result,
  gc::{GcQueue, GcTask},
  job::{DEFAULT_DDL_LEASE_MS, DdlQueue},
};

mod backfill;
mod backfill_driver;
mod backfill_sort;
mod column;
mod column_job;
mod extent;
mod family;
mod flashback;
mod gin;
mod hnsw;
mod index;
mod index_backfill;
mod index_build;
mod index_online;
mod index_stage;
mod recovery;
mod safepoint;
mod schema;
mod table;
mod table_cas;
mod types;

pub use family::{GinBackfillHost, GinPage, GinRow, NoGinHost};
pub use recovery::RECOVERY_MAX_JOBS;
pub use schema::{ConvergenceClock, convergence_backoff};
pub use types::*;

/// Catalog epoch of every database whose descriptors this executor publishes.
type CatalogEpochLi = RefCell<WSieve<(OrgId, DatabaseId), u64>>;

/// Resident catalog epochs before the least recently used database is evicted.
///
/// A node serves a small working set of databases; an unbounded map would keep
/// one entry per observed database and eventually exhaust memory on a cluster
/// with hundreds of millions of them.
const CATALOG_EPOCH_CAP: usize = 1 << 16;

/// Live applied control watermark of every registered core of the local node.
///
/// The argument carries the exact commit timestamp of the fence being waited on
/// when this call owns that local commit; `None` asks for consumed progress
/// only.
pub trait LocalWatermarkSource {
  /// Returns the locally applied control watermark, optionally proving `commit_ts`.
  fn local_applied(&self, commit_ts: Option<u64>) -> Option<u64>;
}

impl LocalWatermarkSource for () {
  #[inline]
  fn local_applied(&self, _commit_ts: Option<u64>) -> Option<u64> {
    None
  }
}

impl<F> LocalWatermarkSource for F
where
  F: Fn(Option<u64>) -> Option<u64>,
{
  #[inline]
  fn local_applied(&self, commit_ts: Option<u64>) -> Option<u64> {
    self(commit_ts)
  }
}

/// Node that shares this process's control-plane watermark registry.
struct LocalNode<W> {
  /// Node identifier used to match one scanned lease row.
  node_id: u64,
  /// Reader of the minimum applied watermark across this node's live cores.
  applied: W,
}

/// DDL executor bound to one storage backend and one shard configuration.
pub struct DdlExecutor<B: KvStore, W = ()> {
  /// Control-plane backend owning `SYS_AUTOID` and identifier allocation.
  sys_backend: B,
  /// Data-plane backend owning user tables and indexes.
  backend: B,
  /// Keyspace codec of the data-plane backend.
  keyspace: KeyspaceCodec,
  /// Keyspace codec of the control-plane backend.
  sys_keyspace: KeyspaceCodec,
  /// Explicit keyspace slot stamped onto GC tasks emitted by this executor.
  keyspace_slot: KeyspaceSlot,
  alloc: SysIdAllocator<KvAutoIdStore<B>>,
  /// Catalog epoch stamped on every descriptor this executor publishes, keyed
  /// by owning database.
  ///
  /// Tracking the epoch per `(org_id, db_id)` keeps one database's
  /// invalidation sequence from raising another's. A database that has not
  /// been observed yet falls back to the seed handed over at construction,
  /// which the owner derives from its resident databases.
  catalog_epoch_li: CatalogEpochLi,
  /// Epoch floor applied until a database is observed through a load, an
  /// invalidation or a descriptor read.
  epoch_floor: u64,
  shard_cnt: u16,
  gc: GcQueue,
  queue: DdlQueue<B>,
  /// Process-local aggregate wake for every watched `SYS_NODE_LEASE` change.
  ///
  /// A barrier waiting on several lagging nodes subscribes to this single
  /// channel instead of selecting one receiver per node, so any node's lease
  /// commit wakes every waiter exactly once.
  node_wake: WatchTx<u64>,
  /// Event-driven followers of the `SYS_NODE_LEASE` rows seen by the barrier.
  node_watch_li: RefCell<BTreeMap<u64, NodeLeaseWatch>>,
  /// Maximum number of range scan tasks one index backfill keeps active.
  backfill_concurrency: usize,
  /// In-memory byte budget of one local index backfill sort run.
  backfill_sort_byte: usize,
  /// Local node whose current watermark outranks the durable lease copy.
  local_node: Option<LocalNode<W>>,
  /// Explicit metadata usage context receiving catalog write deltas.
  meta_usage: MetaUsageCtx,
}

impl<B: KvStore> DdlExecutor<B> {
  /// Creates an executor with its own process-unique DDL lease owner.
  ///
  /// `catalog_epoch` is the epoch floor used until a database is observed
  /// through a load, an invalidation or a descriptor read.
  pub fn new(backend: B, shard_cnt: u16, catalog_epoch: u64) -> Result<Self>
  where
    B: Clone,
  {
    let queue = DdlQueue::new(
      backend.clone(),
      shard_cnt,
      LeaseOwnerId::generate()?,
      DEFAULT_DDL_LEASE_MS,
    )?;
    let default_ks = KeyspaceCodec::from_id(KeyspaceId::DEFAULT);
    let (node_wake, _initial_rx) = watch::channel(0_u64);
    Ok(Self {
      alloc: SysIdAllocator::new(KvAutoIdStore::new(backend.clone()), AutoIdCfg::default())?,
      sys_backend: backend.clone(),
      backend,
      keyspace: default_ks.clone(),
      sys_keyspace: default_ks,
      keyspace_slot: KeyspaceSlot::Sys,
      catalog_epoch_li: RefCell::new(WSieve::with_const_cap::<CATALOG_EPOCH_CAP>()),
      epoch_floor: catalog_epoch,
      shard_cnt,
      gc: GcQueue::new(),
      queue,
      node_wake,
      node_watch_li: RefCell::new(BTreeMap::new()),
      backfill_concurrency: DEFAULT_BACKFILL_CONCURRENCY,
      backfill_sort_byte: DEFAULT_BACKFILL_SORT_BYTE,
      local_node: None,
      meta_usage: MetaUsageCtx::new(),
    })
  }
}

impl<B: KvStore, W> DdlExecutor<B, W> {
  /// Routes committed catalog metadata deltas into an explicit context.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = meta_usage;
    self
  }

  /// Sets the data-plane keyspace codec used to stamp GC tasks and barriers.
  #[must_use]
  pub fn with_keyspace(mut self, keyspace: KeyspaceCodec) -> Self {
    self.keyspace = keyspace;
    self
  }

  /// Sets the control-plane keyspace codec used for `SYS_AUTOID` barriers.
  #[must_use]
  pub fn with_sys_keyspace(mut self, sys_keyspace: KeyspaceCodec) -> Self {
    self.sys_keyspace = sys_keyspace;
    self
  }

  /// Borrows the data-plane keyspace codec.
  #[inline]
  pub fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  /// Borrows the control-plane keyspace codec.
  #[inline]
  pub fn sys_keyspace(&self) -> &KeyspaceCodec {
    &self.sys_keyspace
  }

  /// Overrides the explicit keyspace slot stamped onto emitted GC tasks.
  #[inline]
  pub const fn with_keyspace_slot(mut self, slot: KeyspaceSlot) -> Self {
    self.keyspace_slot = slot;
    self
  }

  /// Explicit keyspace slot stamped onto emitted GC tasks.
  #[inline]
  pub const fn keyspace_slot(&self) -> KeyspaceSlot {
    self.keyspace_slot
  }

  /// Overrides the concurrent range scan cap of one index backfill.
  pub fn with_backfill_concurrency(mut self, concurrency: usize) -> Self {
    self.backfill_concurrency = concurrency.max(1);
    self
  }

  /// Overrides the in-memory byte budget of one index backfill sort run.
  pub fn with_backfill_sort_byte(mut self, sort_byte: usize) -> Self {
    self.backfill_sort_byte = sort_byte.max(1);
    self
  }

  /// Raises the catalog epoch this executor publishes for one database.
  ///
  /// A restart load or a peer invalidation hands the surviving epoch over, so
  /// the next descriptor rewrite continues from it instead of regressing.
  #[inline]
  pub fn observe_catalog_epoch(&self, org_id: OrgId, db_id: DatabaseId, epoch: u64) {
    // An observed database starts from its own epoch, never from another
    // database's floor, so one org can never raise a peer's sequence.
    let key = (org_id, db_id);
    let mut epochs = self.catalog_epoch_li.borrow_mut();
    let next = epochs
      .get(&key)
      .copied()
      .map_or(epoch, |current| current.max(epoch));
    if let Err(err) = epochs.insert_on_evict(key, next, 0, |_, _, _| {}) {
      log::warn!("catalog epoch cache insert failed: {err}");
    }
  }

  /// Highest catalog epoch this executor has observed for one database.
  ///
  /// Zero means the database has never been observed, so the owner keeps its
  /// own resident epoch instead of adopting a guess.
  #[inline]
  pub fn observed_catalog_epoch(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .catalog_epoch_li
      .borrow_mut()
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Catalog epoch the next descriptor write of one database carries.
  ///
  /// A descriptor is never published under epoch zero: the invalidation stream
  /// reserves zero for a deleted table, so a cold or not-yet-loaded database
  /// starts at one.
  #[inline]
  pub fn catalog_epoch(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .catalog_epoch_li
      .borrow_mut()
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or(self.epoch_floor)
      .max(1)
  }

  /// Borrows the storage backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Binds identifier allocation and `SYS_AUTOID` operations to the system
  /// keyspace while user row and index I/O stays on the data keyspace.
  ///
  /// # Errors
  ///
  /// Returns the identifier allocator construction failure.
  pub fn with_sys_backend(mut self, sys_backend: B) -> Result<Self>
  where
    B: Clone,
  {
    self.alloc = SysIdAllocator::new(
      KvAutoIdStore::new(sys_backend.clone()),
      AutoIdCfg::default(),
    )?;
    self.sys_backend = sys_backend;
    Ok(self)
  }

  /// Borrows the control-plane backend that owns `SYS_AUTOID`.
  #[inline]
  pub fn sys_backend(&self) -> &B {
    &self.sys_backend
  }

  /// Installs the live watermark reader of the node running this executor.
  ///
  /// The durable lease row is refreshed by the Infra core, so a barrier in the
  /// same node would wait for a heartbeat it has already satisfied locally.
  /// Reading the in-process registry keeps every local core part of the
  /// convergence decision without depending on that publication round trip.
  /// The `Some(commit_ts)` argument proves only the fence that this core just
  /// committed and never advances the node's consumed watermark.
  pub fn with_local_watermark<F>(self, node_id: u64, applied: F) -> DdlExecutor<B, F>
  where
    F: Fn(Option<u64>) -> Option<u64>,
  {
    DdlExecutor {
      sys_backend: self.sys_backend,
      backend: self.backend,
      keyspace: self.keyspace,
      sys_keyspace: self.sys_keyspace,
      keyspace_slot: self.keyspace_slot,
      alloc: self.alloc,
      catalog_epoch_li: self.catalog_epoch_li,
      epoch_floor: self.epoch_floor,
      shard_cnt: self.shard_cnt,
      gc: self.gc,
      queue: self.queue,
      node_wake: self.node_wake,
      node_watch_li: self.node_watch_li,
      backfill_concurrency: self.backfill_concurrency,
      backfill_sort_byte: self.backfill_sort_byte,
      local_node: Some(LocalNode { node_id, applied }),
      meta_usage: self.meta_usage,
    }
  }

  /// Borrows the sharded job queue used by every DDL job.
  #[inline]
  pub fn queue(&self) -> &DdlQueue<B> {
    &self.queue
  }

  /// Mutably borrows the GC queue.
  #[inline]
  pub fn gc_mut(&mut self) -> &mut GcQueue {
    &mut self.gc
  }

  /// Durable pending GC tasks visible to every node.
  pub async fn gc_pending_li(&self, budget: TimeoutBudget) -> Result<Vec<GcTask>> {
    self.gc.pending_li(&self.backend, budget).await
  }
}
