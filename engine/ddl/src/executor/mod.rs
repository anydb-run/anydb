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

use anydb_autoid::{AutoIdCfg, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{DatabaseId, LeaseOwnerId, TenantId, TimeoutBudget};
use anydb_kv::KvClient;
use ihash::HashMap;

use crate::{
  error::Result,
  gc::{GcQueue, GcTask},
  job::{DEFAULT_DDL_LEASE_MS, DdlQueue},
};

mod backfill;
mod family;
mod flashback;
mod gin;
mod gin_host;
mod hnsw;
mod index;
mod index_build;
mod index_online;
mod schema;
mod table;
mod types;

pub use family::{GinBackfillHost, GinPage, GinRow, NoGinHost};
pub use gin_host::ShardedGinHost;
pub use types::*;

/// Catalog epoch of every database whose descriptors this executor publishes.
type CatalogEpochLi = HashMap<(TenantId, DatabaseId), u64>;

/// DDL executor bound to one TiKV backend and one shard configuration.
pub struct DdlExecutor<B: KvClient> {
  backend: B,
  alloc: SysIdAllocator<TiKvAutoIdStore<B>>,
  /// Catalog epoch stamped on every descriptor this executor publishes, keyed
  /// by owning database.
  ///
  /// Tracking the epoch per `(tenant_id, db_id)` keeps one database's
  /// invalidation sequence from raising another's. A database that has not
  /// been observed yet falls back to the seed handed over at construction,
  /// which the owner derives from its resident databases.
  catalog_epoch_li: RefCell<CatalogEpochLi>,
  /// Epoch floor applied until a database is observed through a load, an
  /// invalidation or a descriptor read.
  epoch_floor: u64,
  shard_cnt: u16,
  gc: GcQueue,
  queue: DdlQueue<B>,
}

impl<B: KvClient> DdlExecutor<B> {
  /// Creates an executor with its own process-unique DDL lease owner.
  ///
  /// `catalog_epoch` is the epoch floor used until a database is observed
  /// through a load, an invalidation or a descriptor read.
  pub fn new(backend: B, shard_cnt: u16, catalog_epoch: u64) -> Result<Self> {
    let queue = DdlQueue::new(
      backend.clone(),
      shard_cnt,
      LeaseOwnerId::generate()?,
      DEFAULT_DDL_LEASE_MS,
    )?;
    Ok(Self {
      alloc: SysIdAllocator::new(TiKvAutoIdStore::new(backend.clone()), AutoIdCfg::default())?,
      backend,
      catalog_epoch_li: RefCell::new(HashMap::default()),
      epoch_floor: catalog_epoch,
      shard_cnt,
      gc: GcQueue::new(),
      queue,
    })
  }

  /// Raises the catalog epoch this executor publishes for one database.
  ///
  /// A restart load or a peer invalidation hands the surviving epoch over, so
  /// the next descriptor rewrite continues from it instead of regressing.
  #[inline]
  pub fn observe_catalog_epoch(&self, tenant_id: TenantId, db_id: DatabaseId, epoch: u64) {
    let mut epoch_li = self.catalog_epoch_li.borrow_mut();
    // An observed database starts from its own epoch, never from another
    // database's floor, so one tenant can never raise a peer's sequence.
    let slot = epoch_li.entry((tenant_id, db_id)).or_insert(epoch);
    *slot = (*slot).max(epoch);
  }

  /// Highest catalog epoch this executor has observed for one database.
  ///
  /// Zero means the database has never been observed, so the owner keeps its
  /// own resident epoch instead of adopting a guess.
  #[inline]
  pub fn observed_catalog_epoch(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .catalog_epoch_li
      .borrow()
      .get(&(tenant_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Catalog epoch the next descriptor write of one database carries.
  ///
  /// A descriptor is never published under epoch zero: the invalidation stream
  /// reserves zero for a deleted table, so a cold or not-yet-loaded database
  /// starts at one.
  #[inline]
  pub fn catalog_epoch(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .catalog_epoch_li
      .borrow()
      .get(&(tenant_id, db_id))
      .copied()
      .unwrap_or(self.epoch_floor)
      .max(1)
  }

  /// Borrows the storage backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Shared DDL shard count.
  #[inline]
  pub const fn shard_cnt(&self) -> u16 {
    self.shard_cnt
  }

  /// Borrows the sharded job queue used by every DDL job.
  #[inline]
  pub fn queue(&self) -> &DdlQueue<B> {
    &self.queue
  }

  /// Borrows the GC queue.
  #[inline]
  pub fn gc(&self) -> &GcQueue {
    &self.gc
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
