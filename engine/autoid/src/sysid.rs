//! Cluster-global identifier allocation on top of the adaptive window cache.
//!
//! Every identifier domain that used to live in the deleted legacy sharded
//! allocator routes through one stateless monotonic window: table, schema, view,
//! sequence, OID, row handle, GIN document, GC task and DDL job numbers. All
//! compute nodes share the same `SYS_AUTOID` watermark row per domain, so a node
//! can be added or restarted without any coordination RPC.

use anydb_base::{DatabaseId, SchemaId, ScopeId, TableId, TenantId, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID};

use crate::{
  cache::BoundedAutoIdCache,
  error::{AutoIdErr, Result},
  model::{AutoIdCfg, AutoIdKey, AutoIdKind},
  store::AutoIdStore,
};

/// Stateless allocator over every cluster-global identifier domain.
pub struct SysIdAllocator<S: AutoIdStore> {
  cache: BoundedAutoIdCache<S>,
}

impl<S: AutoIdStore> SysIdAllocator<S> {
  /// Creates an allocator around `store`.
  pub fn new(store: S, cfg: AutoIdCfg) -> Result<Self> {
    Ok(Self {
      cache: BoundedAutoIdCache::new(store, cfg)?,
    })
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

  /// Allocates one dedicated physical table id.
  pub async fn next_phys_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<i64> {
    let raw = self
      .alloc_budget(AutoIdKind::PhysTable, 0, 0, now_ms, budget)
      .await?;
    if raw < FIRST_USER_PHYS_TABLE_ID {
      return Err(AutoIdErr::Overflow {
        max: AutoIdKind::PhysTable.max_val(),
      });
    }
    Ok(raw)
  }

  /// Allocates one tenant identifier.
  pub async fn next_tenant_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<TenantId> {
    Ok(TenantId::new(
      self
        .alloc_u64(AutoIdKind::Tenant, 0, 0, now_ms, budget)
        .await?,
    ))
  }

  /// Allocates one database identifier.
  pub async fn next_database_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<DatabaseId> {
    Ok(DatabaseId::new(
      self
        .alloc_u64(AutoIdKind::Database, 0, 0, now_ms, budget)
        .await?,
    ))
  }

  /// Allocates one schema identifier.
  pub async fn next_schema_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<SchemaId> {
    Ok(SchemaId::new(
      self
        .alloc_u64(AutoIdKind::Schema, 0, 0, now_ms, budget)
        .await?,
    ))
  }

  /// Allocates one logical table identifier.
  pub async fn next_table_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<TableId> {
    Ok(TableId::new(
      self
        .alloc_u64(AutoIdKind::Table, 0, 0, now_ms, budget)
        .await?,
    ))
  }

  /// Allocates one Mode A isolation scope.
  pub async fn next_scope_id(&self, now_ms: u64, budget: TimeoutBudget) -> Result<ScopeId> {
    Ok(ScopeId::new(
      self
        .alloc_u64(AutoIdKind::Scope, 0, 0, now_ms, budget)
        .await?,
    ))
  }

  /// Allocates one non-negative identifier.
  async fn alloc_u64(
    &self,
    kind: AutoIdKind,
    tenant_id: u64,
    db_id: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let raw = self
      .alloc_budget(kind, tenant_id, db_id, now_ms, budget)
      .await?;
    u64::try_from(raw).map_err(|_| AutoIdErr::Overflow {
      max: kind.max_val(),
    })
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

  /// Allocates one durable GC task id inside `(tenant_id, db_id)`.
  pub async fn next_gc_task_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .alloc_budget(
        AutoIdKind::GcTask,
        tenant_id.get(),
        db_id.get(),
        now_ms,
        budget,
      )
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

  /// Rewrites one watermark, including a downward reset.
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

  /// Drops one resident window only when `watermark` moved below its ceiling.
  pub fn invalidate_if_watermark_below(&self, key: AutoIdKey, watermark: i64) -> bool {
    self.cache.invalidate_if_watermark_below(key, watermark)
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

  /// Drops every resident system-domain window of one logical table.
  pub fn invalidate_table(&self, tenant_id: u64, db_id: u64, table_id: u64) -> usize {
    self.cache.invalidate_table(tenant_id, db_id, table_id)
  }

  /// Drops every resident window after a full-cache invalidation.
  pub fn clear(&self) -> usize {
    self.cache.clear()
  }
}
