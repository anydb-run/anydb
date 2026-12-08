//! Online DDL executor.
//!
//! `TRUNCATE` and `DROP` swap or detach catalog state in one catalog
//! transaction and only enqueue the orphaned ranges, so their cost is `O(1)`
//! in table size. Every catalog mutation also advances `SYS_SCHEMA_VER` and
//! appends a `SYS_SCHEMA_DIFF`, then waits until every live `SYS_NODE_LEASE`
//! reports the new version (or the lease expires), which is the F1 online DDL
//! convergence barrier. A user statement fences its commit through the
//! zero-RPC [`anydb_catalog::SchemaValidator`].

use std::rc::Rc;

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
mod schema;
mod table;
mod types;

pub use family::{GinBackfillHost, GinPage, GinRow, NoGinHost};
pub use gin_host::ShardedGinHost;
pub use types::*;

/// DDL executor bound to one TiKV backend and one shard configuration.
pub struct DdlExecutor<B: KvClient> {
  backend: Rc<B>,
  alloc: SysIdAllocator<TiKvAutoIdStore<B>>,
  catalog_epoch: u64,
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
      LeaseOwnerId::generate(),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let backend = Rc::new(backend);
    Ok(Self {
      alloc: SysIdAllocator::new(
        TiKvAutoIdStore::new(Rc::clone(&backend)),
        AutoIdCfg::default(),
      )?,
      backend,
      catalog_epoch,
      shard_cnt,
      gc: GcQueue::new(),
      queue,
    })
  }

  /// Borrows the storage backend.
  #[inline]
  pub fn backend(&self) -> &B {
    self.backend.as_ref()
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
    self.gc.pending_li(self.backend.as_ref(), budget).await
  }
}
