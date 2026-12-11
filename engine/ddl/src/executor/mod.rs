//! Online DDL executor.
//!
//! `TRUNCATE` and `DROP` swap or detach catalog state in one catalog
//! transaction and only enqueue the orphaned ranges, so their cost is `O(1)`
//! in table size. Every catalog mutation also advances `SYS_SCHEMA_VER` and
//! appends a `SYS_SCHEMA_DIFF`, then waits until every live `SYS_NODE_LEASE`
//! reports the new version (or the lease expires), which is the F1 online DDL
//! convergence barrier. A user statement fences its commit through the
//! zero-RPC [`anydb_catalog::SchemaValidator`].

use core::cell::Cell;

use anydb_autoid::{AutoIdCfg, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_kv::KvClient;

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

/// DDL executor bound to one TiKV backend and one shard configuration.
pub struct DdlExecutor<B: KvClient> {
  backend: B,
  alloc: SysIdAllocator<TiKvAutoIdStore<B>>,
  /// Catalog epoch stamped on every descriptor this executor publishes.
  ///
  /// The owner raises it whenever its database epoch advances, so a restarted
  /// or newly attached core never regresses the persisted sequence.
  catalog_epoch: Cell<u64>,
  shard_cnt: u16,
  gc: GcQueue,
  queue: DdlQueue<B>,
}

impl<B: KvClient> DdlExecutor<B> {
  /// Creates an executor with its own process-unique DDL lease owner.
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
      catalog_epoch: Cell::new(catalog_epoch),
      shard_cnt,
      gc: GcQueue::new(),
      queue,
    })
  }

  /// Raises the catalog epoch this executor publishes.
  ///
  /// A restart load or a peer invalidation hands the surviving epoch over, so
  /// the next descriptor rewrite continues from it instead of regressing.
  #[inline]
  pub fn observe_catalog_epoch(&self, epoch: u64) {
    self.catalog_epoch.set(self.catalog_epoch.get().max(epoch));
  }

  /// Catalog epoch the next descriptor write carries.
  #[inline]
  pub fn catalog_epoch(&self) -> u64 {
    self.catalog_epoch.get()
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
