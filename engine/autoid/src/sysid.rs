//! Cluster-global identifier allocation on top of the adaptive window cache.
//!
//! Every identifier domain that used to live in the deleted legacy sharded
//! allocator routes through one stateless monotonic window: table, schema, view,
//! sequence, OID, row handle, GIN document, GC task and DDL job numbers. All
//! compute nodes share the same `SYS_AUTOID` watermark row per domain, so a node
//! can be added or restarted without any coordination RPC.

use core::{cell::Cell, ops::RangeInclusive};

use anydb_base::{
  DatabaseId, EngineKind, PhysExtent, RoleId, SchemaId, ScopeId, TableId, TenantId, TimeoutBudget,
  biject64,
};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID};

use crate::{
  cache::BoundedAutoIdCache,
  error::{AutoIdErr, Result, check_budget},
  model::{
    AutoIdCfg, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, PHYS_TABLE_BAND_BASE, bounded_sharded_id,
    global_id,
  },
  store::AutoIdStore,
};

/// Length of each physical extent level.
///
/// A lazy first table starts a 64-identifier extent and every exhausted level
/// quadruples the next one, so a catalog with many small tables pays a few
/// large reservations instead of one CAS per table.
const PHYS_EXTENT_SIZE: [u64; 5] = [64, 256, 1_024, 4_096, 65_536];
/// Last identifier of the reserved extent floor, one below the first extent.
const PHYS_EXTENT_FLOOR: i64 = FIRST_USER_PHYS_TABLE_ID - 1;

/// Picks the extent level from the shared durable watermark.
///
/// The cumulative level sizes partition the extents already reserved, so two
/// nodes reading the same watermark choose the same level and a node restart
/// resumes the same growth instead of starting from a process-local zero.
fn extent_level(watermark: i64) -> usize {
  let used = u64::try_from(watermark.saturating_sub(PHYS_EXTENT_FLOOR).max(0)).unwrap_or(u64::MAX);
  let mut acc = 0_u64;
  for (level, size) in PHYS_EXTENT_SIZE.iter().enumerate() {
    acc = acc.saturating_add(*size);
    if used < acc {
      return level;
    }
  }
  PHYS_EXTENT_SIZE.len() - 1
}

/// Stateless allocator over every cluster-global identifier domain.
pub struct SysIdAllocator<S: AutoIdStore> {
  cache: BoundedAutoIdCache<S>,
  /// Rotating shard selector of the cluster-global domains.
  shard_seq: Cell<u64>,
}

impl<S: AutoIdStore> SysIdAllocator<S> {
  /// Creates an allocator around `store`.
  pub fn new(store: S, cfg: AutoIdCfg) -> Result<Self> {
    Ok(Self {
      cache: BoundedAutoIdCache::new(store, cfg)?,
      shard_seq: Cell::new(0),
    })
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
    tenant_id: u64,
    db_id: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let key = AutoIdKey::system(kind, tenant_id, db_id);
    self.cache.alloc_one_budget(key, kind, now_ms, budget).await
  }

  /// Allocates one dedicated physical table id across 64 sharded rows.
  ///
  /// The id lands in the high physical band above
  /// [`crate::PHYS_EXTENT_BAND_END`], so a contiguous
  /// [`Self::next_phys_extent`] segment can never cover it, while the 31-bit
  /// field keeps the id usable beside a 32-bit column id.
  pub async fn next_phys_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<i64> {
    let raw = self
      .alloc_global_bounded(
        AutoIdKind::PhysTable,
        PHYS_TABLE_BAND_BASE as u64,
        AutoIdKey::MAX_COLUMN_TABLE_ID,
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

  /// Allocates one tenant identifier across 64 sharded watermark rows.
  ///
  /// The shard rotates by a bijective scatter of a local counter, so
  /// concurrent creators never contend on one global row and the encoded
  /// identifier keeps the shard in its low bits.
  pub async fn next_tenant_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<TenantId> {
    Ok(TenantId::new(
      self
        .alloc_global_sharded(AutoIdKind::Tenant, now_ms, budget)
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
  ///
  /// The id stays inside the 31-bit field that
  /// [`AutoIdKey::column`] reserves for a logical table.
  pub async fn next_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<TableId> {
    Ok(TableId::new(
      self
        .alloc_global_bounded(
          AutoIdKind::Table,
          0,
          AutoIdKey::MAX_COLUMN_TABLE_ID,
          now_ms,
          budget,
        )
        .await? as u64,
    ))
  }

  /// Allocates one Mode A isolation scope across 64 sharded rows.
  pub async fn next_scope_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<ScopeId> {
    Ok(ScopeId::new(
      self
        .alloc_global_sharded(AutoIdKind::Scope, now_ms, budget)
        .await? as u64,
    ))
  }

  /// Allocates one user OID inside `(tenant_id, db_id)`.
  pub async fn next_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .alloc_budget(
        AutoIdKind::Oid,
        tenant_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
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

  /// Allocates one synthetic row handle inside `(tenant_id, db_id)`.
  pub async fn next_row_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::RowId,
        tenant_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
      .await
  }

  /// Allocates one GIN document number inside `(tenant_id, db_id)`.
  pub async fn next_gin_doc_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::GinDoc,
        tenant_id.get(),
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

  /// Allocates one DDL job id inside one tenant.
  pub async fn next_ddl_job_id(
    &self,
    tenant_id: TenantId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(AutoIdKind::DdlJob, tenant_id.get(), 0, now_ms, budget)
      .await
  }

  /// Allocates one view identifier inside `(tenant_id, db_id)`.
  pub async fn next_view_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::View,
        tenant_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
      .await
  }

  /// Allocates one sequence object identifier inside `(tenant_id, db_id)`.
  pub async fn next_sequence_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::Sequence,
        tenant_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
      .await
  }

  /// Allocates one role identifier scoped to `(tenant, engine)`.
  ///
  /// The key keeps `db_id = 0`, so `DROP DATABASE` over the user
  /// `DatabaseId(1..)` range never purges a role watermark.
  pub async fn next_role_id(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<RoleId> {
    let raw = self
      .cache
      .alloc_one_budget(
        AutoIdKey::role(tenant_id.get(), engine),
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
  /// The first extent of a fresh cluster covers 64 identifiers above the
  /// catalog's user physical-table floor, and each exhausted level quadruples
  /// the next reservation up to 65,536. Extents own a dedicated contiguous
  /// watermark; the level is derived from that shared watermark instead of a
  /// process-local cursor, so every node converges on the same extent size.
  pub async fn next_phys_extent(&self, now_ms: u64, budget: TimeoutBudget) -> Result<PhysExtent> {
    check_budget(&budget)?;
    let kind = AutoIdKind::PhysExtent;
    let key = AutoIdKey::system(kind, 0, 0);
    // Reading the durable watermark is side-effect free when it already sits
    // above zero, so the level follows the shared cursor.
    let watermark = self
      .cache
      .store()
      .rebase(key, 0, kind.max_val(), budget)
      .await?;
    let size = PHYS_EXTENT_SIZE[extent_level(watermark)];
    let range = self
      .cache
      .alloc_batch_budget(key, kind, size, now_ms, budget)
      .await?;
    let start = *range.start();
    let end = range.end().checked_add(1).ok_or(AutoIdErr::Overflow {
      max: kind.max_val(),
    })?;
    PhysExtent::new(start, end).map_err(|_| AutoIdErr::Overflow {
      max: kind.max_val(),
    })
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

  /// Allocates `count` contiguous identifiers for one sequence.
  ///
  /// The range is reserved from the durable watermark in one round trip, so a
  /// cross-core pool hands whole segments to a client instead of one id per
  /// request.
  pub async fn alloc_range(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<RangeInclusive<i64>> {
    self
      .cache
      .alloc_batch_budget(key, kind, count, now_ms, budget)
      .await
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
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .cache
      .remove_table_budget(tenant_id, db_id, table_id, budget)
      .await
  }

  /// Drops every watermark of one `(tenant, database)` pair.
  pub async fn remove_db(&self, tenant_id: u64, db_id: u64, budget: TimeoutBudget) -> Result<()> {
    self.cache.remove_db_budget(tenant_id, db_id, budget).await
  }

  /// Drops every watermark of one tenant.
  pub async fn remove_tenant(&self, tenant_id: u64, budget: TimeoutBudget) -> Result<()> {
    self.cache.remove_tenant_budget(tenant_id, budget).await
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

  /// Drops every resident window of one `(tenant, database)` pair.
  pub fn invalidate_db(&self, tenant_id: u64, db_id: u64) -> usize {
    self.cache.invalidate_db(tenant_id, db_id)
  }

  /// Drops every resident window of one tenant.
  pub fn invalidate_tenant(&self, tenant_id: u64) -> usize {
    self.cache.invalidate_tenant(tenant_id)
  }

  /// Drops every resident user-column window of one auto-id table component.
  pub fn invalidate_table(&self, tenant_id: u64, db_id: u64, table_key: u64) -> usize {
    self.cache.invalidate_table(tenant_id, db_id, table_key)
  }

  /// Drops every resident window after a full-cache invalidation.
  pub fn clear(&self) -> usize {
    self.cache.clear()
  }
}
