//! Cluster-global identifier allocation on top of the adaptive window cache.
//!
//! Every identifier domain that used to live in the deleted legacy sharded
//! allocator routes through one stateless monotonic window: table, schema, view,
//! sequence, OID, row handle, GIN document, GC task and DDL job numbers. All
//! compute nodes share the same `SYS_AUTOID` watermark row per domain, so a node
//! can be added or restarted without any coordination RPC.

use core::cell::Cell;

use anydb_base::{
  DatabaseId, OrgId, PhysExtent, RoleId, SchemaId, TableId, TimeoutBudget, biject64,
};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID};
use anydb_spi_type::EngineId;
use hio_exec::salt::instance_salt;

use crate::{
  cache::BoundedAutoIdCache,
  error::{AutoIdErr, Result, check_budget},
  model::{
    AutoIdCfg, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, PHYS_TABLE_BAND_BASE, bounded_sharded_id,
    global_id,
  },
  store::AutoIdStore,
};

/// Salt sequence used to derive the process-local shard offset.
const SHARD_SEED_SEQ: u64 = 0x5359_5349_4453_4545;

/// Stateless allocator over every cluster-global identifier domain.
pub struct SysIdAllocator<S: AutoIdStore> {
  cache: BoundedAutoIdCache<S>,
  /// Rotating shard selector of the cluster-global domains.
  shard_seq: Cell<u64>,
}

impl<S: AutoIdStore> SysIdAllocator<S> {
  /// Creates an allocator around `store` with a randomized initial shard offset.
  pub fn new(store: S, cfg: AutoIdCfg) -> Result<Self> {
    let cache = BoundedAutoIdCache::new(store, cfg)?;
    let seed = biject64(instance_salt(SHARD_SEED_SEQ));
    Ok(Self {
      cache,
      shard_seq: Cell::new(seed),
    })
  }

  /// Overrides the initial shard offset with a deterministic seed.
  ///
  /// Replay and simulation harnesses pin the shard rotation through this
  /// seed instead of relying on the process-instance salt.
  #[must_use]
  pub fn with_shard_seed(self, seed: u64) -> Self {
    self.shard_seq.set(biject64(seed));
    self
  }

  /// Rotates to the next shard of a cluster-global domain.
  fn next_shard(&self) -> u64 {
    let tag = self.shard_seq.get().wrapping_add(1);
    self.shard_seq.set(tag);
    biject64(tag) & (GLOBAL_SHARD_CNT - 1)
  }

  /// Allocates one identifier under an explicit statement budget.
  async fn alloc_budget(
    &self,
    kind: AutoIdKind,
    org_id: u64,
    db_id: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let key = AutoIdKey::system(kind, org_id, db_id);
    self.cache.alloc_one_budget(key, kind, now_ms, budget).await
  }

  /// Allocates one dedicated physical table id across 64 sharded rows.
  ///
  /// The id lands in the high physical band above
  /// [`anydb_base::PHYS_EXTENT_BAND_END`], so a contiguous
  /// [`Self::next_phys_extent`] segment can never cover it.
  pub async fn next_phys_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<i64> {
    let raw = self
      .alloc_global_bounded(
        AutoIdKind::PhysTable,
        PHYS_TABLE_BAND_BASE as u64,
        i64::MAX as u64,
        now_ms,
        budget,
      )
      .await?;
    if raw < FIRST_USER_PHYS_TABLE_ID {
      return Err(AutoIdErr::Overflow {
        max: AutoIdKind::PhysTable.max_val(),
      });
    }
    Ok(raw)
  }

  /// Allocates one org identifier across 64 sharded watermark rows.
  ///
  /// The shard rotates by a bijective scatter of a local counter, so
  /// concurrent creators never contend on one global row and the encoded
  /// identifier keeps the shard in its low bits.
  pub async fn next_org_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<OrgId> {
    Ok(OrgId::new(
      self
        .alloc_global_sharded(AutoIdKind::Org, now_ms, budget)
        .await? as u64,
    ))
  }

  /// Allocates one database identifier across 64 sharded rows.
  pub async fn next_database_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<DatabaseId> {
    Ok(DatabaseId::new(
      self
        .alloc_global_sharded(AutoIdKind::Database, now_ms, budget)
        .await? as u64,
    ))
  }

  /// Allocates one schema identifier across 64 sharded rows.
  pub async fn next_schema_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<SchemaId> {
    Ok(SchemaId::new(
      self
        .alloc_global_sharded(AutoIdKind::Schema, now_ms, budget)
        .await? as u64,
    ))
  }

  /// Allocates one logical table identifier across 64 sharded rows.
  pub async fn next_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<TableId> {
    Ok(TableId::new(
      self
        .alloc_global_sharded(AutoIdKind::Table, now_ms, budget)
        .await? as u64,
    ))
  }

  /// Allocates one user OID inside `(org_id, db_id)`.
  pub async fn next_oid(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .alloc_budget(AutoIdKind::Oid, org_id.get(), db_id.get(), now_ms, budget)
      .await?;
    let oid = u32::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: AutoIdKind::Oid.max_val(),
    })?;
    if oid < FIRST_USER_OID {
      return Err(AutoIdErr::Overflow {
        max: AutoIdKind::Oid.max_val(),
      });
    }
    Ok(oid)
  }

  /// Allocates one synthetic row handle inside `(org_id, db_id)`.
  pub async fn next_row_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(AutoIdKind::RowId, org_id.get(), db_id.get(), now_ms, budget)
      .await
  }

  /// Allocates one GIN document number inside `(org_id, db_id)`.
  pub async fn next_gin_doc_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::GinDoc,
        org_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
      .await
  }

  /// Allocates one cluster-global durable GC task id across 64 shards.
  pub async fn next_gc_task_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<i64> {
    self
      .alloc_global_sharded(AutoIdKind::GcTask, now_ms, budget)
      .await
  }

  /// Allocates one DDL job id inside one org.
  pub async fn next_ddl_job_id(
    &self,
    org_id: OrgId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(AutoIdKind::DdlJob, org_id.get(), 0, now_ms, budget)
      .await
  }

  /// Allocates one view identifier inside `(org_id, db_id)`.
  pub async fn next_view_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(AutoIdKind::View, org_id.get(), db_id.get(), now_ms, budget)
      .await
  }

  /// Allocates one role identifier scoped to `(org, engine)`.
  ///
  /// The key keeps `db_id = 0`, so `DROP DATABASE` over the user
  /// `DatabaseId(1..)` range never purges a role watermark.
  pub async fn next_role_id(
    &self,
    org_id: OrgId,
    engine: EngineId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<RoleId> {
    let raw = self
      .cache
      .alloc_one_budget(
        AutoIdKey::role(org_id.get(), engine),
        AutoIdKind::Role,
        now_ms,
        budget,
      )
      .await?;
    let id = u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: AutoIdKind::Role.max_val(),
    })?;
    Ok(RoleId::new(id))
  }

  /// Allocates one lazy physical table extent.
  ///
  /// The extent length is computed inside the `AutoIdStore` transaction from
  /// the authoritative watermark rather than a stale process-local cache, so
  /// concurrent cores never pick mismatched growth steps.
  pub async fn next_phys_extent(&self, _now_ms: u64, budget: TimeoutBudget) -> Result<PhysExtent> {
    check_budget(&budget)?;
    let kind = AutoIdKind::PhysExtent;
    let key = AutoIdKey::system(kind, 0, 0);
    let (start, end_inclusive, _commit_ts) = self
      .cache
      .store()
      .fetch_phys_extent(key, kind.first_val(), kind.max_val(), budget)
      .await?;
    let end = end_inclusive.checked_add(1).ok_or(AutoIdErr::Overflow {
      max: kind.max_val(),
    })?;
    PhysExtent::new(start, end).map_err(|_| AutoIdErr::Overflow {
      max: kind.max_val(),
    })
  }

  /// Allocates one control-plane identifier for `category` across 64 sharded
  /// `SYS_AUTOID` watermark rows backed by the bounded per-core window cache.
  ///
  /// Every returned identifier is strictly non-zero (`>= 64`, disjoint from
  /// bootstrap seed identifiers) and globally unique across shards and nodes
  /// via [`global_id`].
  pub async fn next_global_id(
    &self,
    category: u8,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    if category == 0 {
      return Err(AutoIdErr::Config {
        reason: "global_alloc category must not be zero",
      });
    }
    let shard = self.next_shard();
    let key = AutoIdKey::global_alloc(category, shard);
    let raw = self
      .cache
      .alloc_one_budget(key, AutoIdKind::GlobalAlloc, now_ms, budget)
      .await?;
    let seq = u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: AutoIdKind::GlobalAlloc.max_val(),
    })?;
    let id = global_id(seq, shard).ok_or(AutoIdErr::Overflow {
      max: AutoIdKind::GlobalAlloc.max_val(),
    })?;
    u64::try_from(id).map_err(|_| AutoIdErr::Overflow {
      max: AutoIdKind::GlobalAlloc.max_val(),
    })
  }

  /// Allocates one compact control-plane identifier for `category`.
  ///
  /// The category owns one durable `SYS_AUTOID` watermark row, and each core
  /// reserves a contiguous window from it, so identifiers stay small, dense
  /// and strictly increasing while the hot row is touched once per window
  /// instead of once per identifier. The first identifier is `1`; callers that
  /// must never reuse an explicitly inserted identifier raise the durable
  /// watermark through [`Self::force_rebase`] with [`AutoIdKey::global_seq`].
  pub async fn next_global_seq(
    &self,
    category: u8,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    if category == 0 {
      return Err(AutoIdErr::Config {
        reason: "global_alloc category must not be zero",
      });
    }
    let key = AutoIdKey::global_seq(category);
    let raw = self
      .cache
      .alloc_one_budget(key, AutoIdKind::GlobalSeq, now_ms, budget)
      .await?;
    u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: AutoIdKind::GlobalSeq.max_val(),
    })
  }

  /// Allocates `count` globally unique control-plane identifiers for `category`
  /// in one shard window reservation when the cached window is short.
  pub async fn next_global_id_batch(
    &self,
    category: u8,
    count: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    if category == 0 {
      return Err(AutoIdErr::Config {
        reason: "global_alloc category must not be zero",
      });
    }
    if count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let shard = self.next_shard();
    let key = AutoIdKey::global_alloc(category, shard);
    let range = self
      .cache
      .alloc_batch_budget(key, AutoIdKind::GlobalAlloc, count, now_ms, budget)
      .await?;
    let cap = usize::try_from(count).map_err(|_| AutoIdErr::BadCount { count })?;
    let mut out = Vec::with_capacity(cap);
    for raw in range {
      let seq = u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
        max: AutoIdKind::GlobalAlloc.max_val(),
      })?;
      let id = global_id(seq, shard).ok_or(AutoIdErr::Overflow {
        max: AutoIdKind::GlobalAlloc.max_val(),
      })?;
      let id_u64 = u64::try_from(id).map_err(|_| AutoIdErr::Overflow {
        max: AutoIdKind::GlobalAlloc.max_val(),
      })?;
      out.push(id_u64);
    }
    Ok(out)
  }

  /// Drops every resident control-plane window for `category` across all shards.
  pub fn invalidate_global(&self, category: u8) -> usize {
    if category == 0 {
      return 0;
    }
    let mut dropped = 0;
    for shard in 0..GLOBAL_SHARD_CNT {
      if self
        .cache
        .invalidate(AutoIdKey::global_alloc(category, shard))
      {
        dropped += 1;
      }
    }
    dropped
  }

  /// Allocates one identifier of a 64-shard cluster-global domain.
  async fn alloc_global_sharded(
    &self,
    kind: AutoIdKind,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let shard = self.next_shard();
    let key = AutoIdKey::system(kind, 0, shard);
    let raw = self
      .cache
      .alloc_one_budget(key, kind, now_ms, budget)
      .await?;
    let seq = u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: kind.max_val(),
    })?;
    global_id(seq, shard).ok_or(AutoIdErr::Overflow {
      max: kind.max_val(),
    })
  }

  /// Allocates one bounded identifier of a 64-shard domain.
  async fn alloc_global_bounded(
    &self,
    kind: AutoIdKind,
    offset: u64,
    max: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let shard = self.next_shard();
    let key = AutoIdKey::system(kind, 0, shard);
    let raw = self
      .cache
      .alloc_one_budget(key, kind, now_ms, budget)
      .await?;
    let seq = u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: kind.max_val(),
    })?;
    bounded_sharded_id(seq, shard, offset, max).ok_or(AutoIdErr::Overflow {
      max: kind.max_val(),
    })
  }

  /// Raises one watermark to at least `next_val` without ever lowering it.
  pub async fn force_rebase(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .cache
      .force_rebase_budget(key, kind, next_val, budget)
      .await
  }

  /// Rewrites one watermark exactly, including a downward reset.
  pub async fn reset(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self.cache.reset_budget(key, kind, next_val, budget).await
  }

  /// Drops one watermark and its resident window.
  pub async fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<()> {
    self.cache.remove_budget(key, budget).await
  }

  /// Drops every column watermark of one logical table.
  pub async fn remove_table(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .cache
      .remove_table_budget(org_id, db_id, table_id, budget)
      .await
  }

  /// Drops every watermark of one `(org, database)` pair.
  pub async fn remove_db(&self, org_id: u64, db_id: u64, budget: TimeoutBudget) -> Result<()> {
    self.cache.remove_db_budget(org_id, db_id, budget).await
  }

  /// Drops every watermark of one org.
  pub async fn remove_org(&self, org_id: u64, budget: TimeoutBudget) -> Result<()> {
    self.cache.remove_org_budget(org_id, budget).await
  }

  /// Drops one resident window without touching the durable watermark.
  pub fn invalidate(&self, key: AutoIdKey) -> bool {
    self.cache.invalidate(key)
  }

  /// Drops one resident window only when `watermark` moved below its ceiling
  /// in a commit strictly newer than the window's reservation.
  pub fn invalidate_if_watermark_below_at(
    &self,
    key: AutoIdKey,
    watermark: i64,
    commit_ts: u64,
  ) -> bool {
    self
      .cache
      .invalidate_if_watermark_below_at(key, watermark, commit_ts)
  }

  /// Drops every resident window of one `(org, database)` pair.
  pub fn invalidate_db(&self, org_id: u64, db_id: u64) -> usize {
    self.cache.invalidate_db(org_id, db_id)
  }

  /// Drops every resident window of one org.
  pub fn invalidate_org(&self, org_id: u64) -> usize {
    self.cache.invalidate_org(org_id)
  }

  /// Drops every resident user-column window of one auto-id table component.
  pub fn invalidate_table(&self, org_id: u64, db_id: u64, table_key: u64) -> usize {
    self.cache.invalidate_table(org_id, db_id, table_key)
  }

  /// Drops every resident window after a full-cache invalidation.
  pub fn clear(&self) -> usize {
    self.cache.clear()
  }
}
