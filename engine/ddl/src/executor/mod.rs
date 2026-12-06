//! Online DDL executor.
//!
//! `TRUNCATE` and `DROP` swap or detach catalog state in one catalog
//! transaction and only enqueue the orphaned ranges, so their cost is `O(1)`
//! in table size. Every catalog mutation also advances `SYS_SCHEMA_VER` and
//! appends a `SYS_SCHEMA_DIFF`, then waits until every live `SYS_NODE_LEASE`
//! reports the new version (or the lease expires), which is the F1 online DDL
//! convergence barrier. A user statement fences its commit through
//! [`SchemaValidator`].

use anydb_tuple::RowV2;
use hio_sync::AbortSource;
mod backfill;
mod flashback;
mod index;

use std::{rc::Rc, time::Instant};

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, IndexId, KeyRange, ScopeId, SqlType, TableId, TenantId, TimeoutBudget,
  TimeoutKind, strinc, tso_physical_ms,
};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, IndexMeta, IndexState, NodeLease,
  SchemaDiff, SchemaDiffKind, SchemaVer, TableExtList, TableMeta, gc_task_key, node_lease_prefix,
  obj_key, oid_key, oid_value, schema_diff_key, schema_ver_key,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{decode_row, index_scope_range};
use hio::maybe_yield;
use hio_sync::AbortToken;
use log::warn;

use crate::{
  error::{Error, Result},
  gc::{GcQueue, GcTask, physical_range_li, range_pair, scope_range_li},
  job::{
    DdlJob, DdlJobState, active_key, archive_key, commit_mutation_li, commit_mutation_li_at,
    shard_of,
  },
};

/// Maximum keys loaded per snapshot page during chunked flashback.
pub(crate) const FLASHBACK_SCAN_PAGE: u32 = 1_024;
/// Upper bound on convergence polling rounds.
const SCHEMA_WAIT_ROUNDS: u32 = 1_024;
/// Fixed page size of a `SYS_NODE_LEASE` convergence scan.
const NODE_LEASE_PAGE: u32 = 256;

/// One half-open logical range handed to a backfill scan task.
pub(crate) type BackfillRange = (Vec<u8>, Vec<u8>);

/// Logical byte counters a DDL commit must reset immediately.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetTableByte {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Table whose logical bytes go to zero.
  pub table_id: TableId,
}

impl ResetTableByte {
  /// Builds the reset marker of one table descriptor.
  #[inline]
  pub const fn for_table(meta: &TableMeta) -> Self {
    Self {
      tenant_id: meta.tenant_id,
      db_id: meta.db_id,
      table_id: meta.table_id,
    }
  }
}

/// Result of one catalog-changing DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DdlOutcome {
  /// Commit timestamp shared by the catalog row and the data transaction.
  pub commit_ts: u64,
  /// New table schema version.
  pub table_version: u64,
  /// Physical table id that becomes unreachable, when a swap happened.
  pub old_phys_table_id: i64,
  /// New physical table id, absent for `DROP TABLE`.
  pub new_phys_table_id: Option<i64>,
  /// Old Mode A scope, absent for Mode B.
  pub old_scope_id: Option<u64>,
  /// New Mode A scope, absent for Mode B and `DROP TABLE`.
  pub new_scope_id: Option<u64>,
  /// Queued GC task, when ranges became unreachable.
  pub gc_task_id: Option<u64>,
  /// Logical byte counters to clear on commit.
  pub reset_byte_li: Vec<ResetTableByte>,
}

/// Report of one `ADD COLUMN`.
#[derive(Debug, Clone, PartialEq)]
pub struct AddColumnReport {
  /// Descriptor with the new column and a bumped table version.
  pub meta: TableMeta,
  /// Commit timestamp of the catalog write.
  pub commit_ts: u64,
  /// Backfill job for a volatile default, absent for a constant default.
  pub backfill: Option<BackfillJob>,
}

/// Result of one online `CREATE INDEX`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateIndexReport {
  /// Descriptor with the index in `Public` state.
  pub meta: TableMeta,
  /// Commit timestamp of the final state transition.
  pub commit_ts: u64,
  /// Rows visited by the snapshot backfill.
  pub backfilled_n: usize,
  /// Persisted `SYS_DDL_JOB` identifier.
  pub job_id: u64,
  /// Shard that holds the job row.
  pub shard: u16,
}

/// Batched rewrite of rows whose new column needs a per-row value.
#[derive(Debug, Clone, PartialEq)]
pub struct BackfillJob {
  /// Descriptor that already contains the new column.
  pub table: TableMeta,
  /// New column, without a constant default.
  pub column: ColumnMeta,
  /// Primary-key column used to open the table store.
  pub handle_col: ColId,
}

/// Outcome of one flashback.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlashbackOutcome {
  /// Rows rewritten to their target value.
  pub applied_n: usize,
  /// Rows deleted because they did not exist at the target.
  pub deleted_n: usize,
  /// Whether the Region-level hook ran instead of the diff apply.
  pub isolated: bool,
  /// Commit timestamp of the diff apply.
  pub commit_ts: u64,
}

/// Region-level flashback hook used only for isolated physical tables.
///
/// The methods are asynchronous `!Send` RPITIT so a real TiKV 9 client can
/// issue `KvPrepareFlashbackToVersion` and `KvFlashbackToVersion` without
/// blocking the reactor thread.
/// Deadline and cancellation shared by one long-running DDL call.
#[derive(Debug, Clone, Copy)]
pub struct DdlCall<'a> {
  /// Statement or transaction deadline.
  pub budget: TimeoutBudget,
  /// Cooperative cancellation token.
  pub abort: &'a AbortToken,
}

/// Target and authorization of one flashback request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlashbackTarget {
  /// Historical timestamp to restore.
  pub target_ts: u64,
  /// Whether the caller proved administrator authorization.
  pub authorized: bool,
}

pub trait RegionFlashbackHook {
  /// Freezes the Region and kills conflicting locks.
  fn prepare(
    &mut self,
    phys_table_id: i64,
    target_ts: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;

  /// Runs the Region flashback and returns its commit timestamp.
  fn flashback(
    &mut self,
    phys_table_id: i64,
    target_ts: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<u64>>;
}

/// Creates an un-aborted token for entry points that do not yet expose one.
pub(crate) fn detached_abort() -> AbortToken {
  AbortSource::new().token()
}

/// Commit fence a user transaction installs before publishing its writes.
///
/// The statement records the descriptor version it was planned against; a DDL
/// that advanced the version after that plan makes the commit fail with a
/// serialization failure instead of writing data through a stale schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaValidator {
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  version: u64,
}

impl SchemaValidator {
  /// Builds a fence from one planned descriptor.
  #[inline]
  pub const fn from_meta(meta: &TableMeta) -> Self {
    Self {
      tenant_id: meta.tenant_id.get(),
      db_id: meta.db_id.get(),
      schema_id: meta.schema_id.get(),
      table_id: meta.table_id.get(),
      version: meta.table_version,
    }
  }

  /// Compares this fence against an already loaded descriptor.
  pub fn check_meta(&self, meta: &TableMeta) -> Result<()> {
    if meta.table_version == self.version {
      Ok(())
    } else {
      Err(Error::SchemaFence {
        table_id: self.table_id,
        expected: self.version,
        actual: meta.table_version,
      })
    }
  }

  /// Reloads the descriptor and compares it against this fence.
  pub async fn check<B: KvClient>(&self, backend: &B, budget: TimeoutBudget) -> Result<()> {
    let ts = backend.tso().await?;
    let (meta, _) = read_table_at(
      backend,
      (self.tenant_id, self.db_id, self.schema_id, self.table_id),
      ts,
      budget,
    )
    .await?
    .ok_or(Error::TableNotFound(self.table_id))?;
    self.check_meta(&meta)
  }
}

/// DDL executor bound to one TiKV backend and one shard configuration.
pub struct DdlExecutor<B: KvClient> {
  backend: Rc<B>,
  alloc: SysIdAllocator<TiKvAutoIdStore<B>>,
  catalog_epoch: u64,
  shard_cnt: u16,
  gc: GcQueue,
}

impl<B: KvClient> DdlExecutor<B> {
  /// Creates an executor.
  pub fn new(backend: B, shard_cnt: u16, catalog_epoch: u64) -> Result<Self> {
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

  /// Publishes one table descriptor and its reverse OID row atomically.
  pub async fn create_table(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<DdlOutcome> {
    self
      .create_table_with_ext(meta, &TableExtList::default(), budget)
      .await
  }

  /// Publishes one table descriptor with explicit dialect extensions.
  pub async fn create_table_with_ext(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let start_ts = self.backend.tso().await?;
    let mut mutation_li = table_pair_li(meta, self.catalog_epoch, ext_li)?;
    // A concurrent CREATE of the same object or OID must conflict instead of
    // being silently overwritten.
    for entry in &mut mutation_li {
      entry.assertion = Some(Assertion::NotExist);
    }
    let (ver, schema_li) = self
      .schema_mutation_li(meta, start_ts, SchemaDiffKind::Create, budget)
      .await?;
    mutation_li.extend(schema_li);
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    Ok(DdlOutcome {
      commit_ts,
      table_version: meta.table_version,
      old_phys_table_id: meta.phys_table_id,
      new_phys_table_id: Some(meta.phys_table_id),
      old_scope_id: meta.scope_id.map(ScopeId::get),
      new_scope_id: meta.scope_id.map(ScopeId::get),
      gc_task_id: None,
      reset_byte_li: Vec::new(),
    })
  }

  /// Swaps the physical identity of a table in one catalog transaction.
  pub async fn truncate_table(
    &mut self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let start_ts = self.backend.tso().await?;
    let (current, ext_li) = read_required(self.backend.as_ref(), meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let index_id_li = index_id_li(&current)?;
    let mut next = current.clone();
    next.table_version = next.table_version.saturating_add(1);
    let (old_phys, new_phys, old_scope, new_scope, range_li) = match current.scope_id {
      Some(scope) => {
        let new_scope_id = self.alloc.next_scope_id(0, budget).await?;
        next.scope_id = Some(new_scope_id);
        (
          current.phys_table_id,
          current.phys_table_id,
          Some(scope.get()),
          Some(new_scope_id.get()),
          scope_range_li(current.phys_table_id, scope.get(), &index_id_li),
        )
      }
      None => {
        let new_phys_id = self.alloc.next_phys_table_id(0, budget).await?;
        next.phys_table_id = new_phys_id;
        (
          current.phys_table_id,
          new_phys_id,
          None,
          None,
          physical_range_li(current.phys_table_id),
        )
      }
    };
    let task_id = self
      .next_task_id(
        current.tenant_id.get(),
        current.db_id.get(),
        start_ts,
        budget,
      )
      .await?;
    let task = GcTask::new(
      task_id,
      current.tenant_id.get(),
      start_ts,
      old_phys,
      old_scope,
      range_li,
    );
    let (ver, mut mutation_li) = self
      .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
      .await?;
    let obj = obj_key(
      next.tenant_id.get(),
      next.db_id.get(),
      next.schema_id.get(),
      next.table_id.get(),
    );
    mutation_li.push(
      MutationEntry::put(&obj, &next.encode_with_ext(self.catalog_epoch, &ext_li)?)
        .with_assertion(Assertion::Exist),
    );
    let gc_key = gc_task_key(task.tenant_id, task.task_id);
    mutation_li
      .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
      warn!(
        "GC task {} stayed open after its DDL committed: {err}",
        task.task_id
      );
    }
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    // The swapped physical identity invalidates every cached window even when
    // identity continues; `restart_identity` rewrites the durable watermark.
    self.invalidate_table_auto_id(&current);
    Ok(DdlOutcome {
      commit_ts,
      table_version: next.table_version,
      old_phys_table_id: old_phys,
      new_phys_table_id: Some(new_phys),
      old_scope_id: old_scope,
      new_scope_id: new_scope,
      gc_task_id: Some(task_id),
      reset_byte_li: vec![ResetTableByte::for_table(&current)],
    })
  }

  /// Detaches one table descriptor and durably queues every one of its ranges.
  pub async fn drop_table(
    &mut self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    let start_ts = self.backend.tso().await?;
    let (current, _ext_li) = read_required(self.backend.as_ref(), meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let index_id_li = index_id_li(&current)?;
    let range_li = match current.scope_id {
      Some(scope) => scope_range_li(current.phys_table_id, scope.get(), &index_id_li),
      None => physical_range_li(current.phys_table_id),
    };
    let task_id = self
      .next_task_id(
        current.tenant_id.get(),
        current.db_id.get(),
        start_ts,
        budget,
      )
      .await?;
    let task = GcTask::new(
      task_id,
      current.tenant_id.get(),
      start_ts,
      current.phys_table_id,
      current.scope_id.map(ScopeId::get),
      range_li,
    );
    let (ver, mut mutation_li) = self
      .schema_mutation_li(&current, start_ts, SchemaDiffKind::Drop, budget)
      .await?;
    let obj = obj_key(
      current.tenant_id.get(),
      current.db_id.get(),
      current.schema_id.get(),
      current.table_id.get(),
    );
    mutation_li.push(MutationEntry::delete(&obj).with_assertion(Assertion::Exist));
    if current.pg_oid >= FIRST_USER_OID {
      let oid = oid_key(current.tenant_id.get(), current.db_id.get(), current.pg_oid);
      mutation_li.push(MutationEntry::delete(&oid).with_assertion(Assertion::Exist));
    }
    let gc_key = gc_task_key(task.tenant_id, task.task_id);
    mutation_li
      .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
      warn!(
        "GC task {} stayed open after its DDL committed: {err}",
        task.task_id
      );
    }
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    // The table is gone, so its column watermarks no longer belong to any
    // relation and are removed instead of waiting for the next identity reuse.
    self.remove_table_auto_id(&current, budget).await;
    Ok(DdlOutcome {
      commit_ts,
      table_version: current.table_version,
      old_phys_table_id: current.phys_table_id,
      new_phys_table_id: None,
      old_scope_id: current.scope_id.map(ScopeId::get),
      new_scope_id: None,
      gc_task_id: Some(task_id),
      reset_byte_li: vec![ResetTableByte::for_table(&current)],
    })
  }

  /// Publishes a changed descriptor without changing the physical identity.
  pub async fn alter_table(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<DdlOutcome> {
    let start_ts = self.backend.tso().await?;
    let (_current, ext_li) = read_required(self.backend.as_ref(), meta, start_ts, budget).await?;
    self
      .alter_table_with_ext_at(meta, &ext_li, start_ts, budget)
      .await
  }

  /// Publishes a descriptor with explicit dialect extensions.
  pub async fn alter_table_with_ext(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    let start_ts = self.backend.tso().await?;
    self
      .alter_table_with_ext_at(meta, ext_li, start_ts, budget)
      .await
  }

  /// Applies one descriptor change against the snapshot at `start_ts`.
  async fn alter_table_with_ext_at(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    let (current, _) = read_required(self.backend.as_ref(), meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    if current.pg_oid != meta.pg_oid {
      return Err(Error::InvalidTable("alter cannot change the pg_oid"));
    }
    let mut next = meta.clone();
    next.table_version = current.table_version.saturating_add(1);
    let (ver, mut mutation_li) = self
      .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
      .await?;
    let obj = obj_key(
      next.tenant_id.get(),
      next.db_id.get(),
      next.schema_id.get(),
      next.table_id.get(),
    );
    mutation_li.push(
      MutationEntry::put(&obj, &next.encode_with_ext(self.catalog_epoch, ext_li)?)
        .with_assertion(Assertion::Exist),
    );
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    Ok(DdlOutcome {
      commit_ts,
      table_version: next.table_version,
      old_phys_table_id: next.phys_table_id,
      new_phys_table_id: Some(next.phys_table_id),
      old_scope_id: next.scope_id.map(ScopeId::get),
      new_scope_id: next.scope_id.map(ScopeId::get),
      gc_task_id: None,
      reset_byte_li: Vec::new(),
    })
  }

  /// Adds a column without rewriting existing rows.
  pub async fn add_column(
    &self,
    meta: &TableMeta,
    column: ColumnMeta,
    volatile: bool,
    handle_col: ColId,
    budget: TimeoutBudget,
  ) -> Result<AddColumnReport> {
    validate_table(meta)?;
    if column.col_id.get() < 1 {
      return Err(Error::InvalidTable("column ids must be at least one"));
    }
    let start_ts = self.backend.tso().await?;
    let (current, ext_li) = read_required(self.backend.as_ref(), meta, start_ts, budget).await?;
    validate_same_identity(&current, meta)?;
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    if current.column(column.col_id).is_some() {
      return Err(Error::InvalidTable("column already exists"));
    }
    if current
      .column_li
      .iter()
      .any(|existing| existing.name == column.name)
    {
      return Err(Error::InvalidTable("column name already exists"));
    }
    let mut next = current.clone();
    next.table_version = current.table_version.saturating_add(1);
    let mut column = column;
    if volatile {
      column.default_val = None;
    }
    next.column_li.push(column.clone());
    next.column_li.sort_by_key(|item| item.col_id.get());
    validate_column_li(&next)?;
    let (ver, mut mutation_li) = self
      .schema_mutation_li(&next, start_ts, SchemaDiffKind::Alter, budget)
      .await?;
    let obj = obj_key(
      next.tenant_id.get(),
      next.db_id.get(),
      next.schema_id.get(),
      next.table_id.get(),
    );
    mutation_li.push(
      MutationEntry::put(&obj, &next.encode_with_ext(self.catalog_epoch, &ext_li)?)
        .with_assertion(Assertion::Exist),
    );
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    let backfill = volatile.then(|| BackfillJob {
      table: next.clone(),
      column,
      handle_col,
    });
    Ok(AddColumnReport {
      meta: next,
      commit_ts,
      backfill,
    })
  }

  /// Publishes a schema version bump and its incremental diff atomically.
  async fn schema_mutation_li(
    &self,
    meta: &TableMeta,
    start_ts: u64,
    kind: SchemaDiffKind,
    budget: TimeoutBudget,
  ) -> Result<(u64, Vec<MutationEntry>)> {
    let tenant_id = meta.tenant_id;
    let db_id = meta.db_id;
    let ver_key = schema_ver_key();
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![ver_key.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    let current = raw.as_deref().map(SchemaVer::decode).transpose()?;
    let next_ver = current.map_or(1, |ver| ver.version.saturating_add(1));
    let assertion = if current.is_some() {
      Assertion::Exist
    } else {
      Assertion::NotExist
    };
    let ver_value = SchemaVer {
      version: next_ver,
      updated_ts_ms: tso_physical_ms(start_ts),
    };
    let diff = SchemaDiff {
      version: next_ver,
      kind,
      tenant_id,
      db_id,
      schema_id: meta.schema_id,
      old_schema_id: None,
      table_id: meta.table_id,
      old_table_id: None,
      payload: Vec::new(),
    };
    Ok((
      next_ver,
      vec![
        MutationEntry::put(&ver_key, &ver_value.encode()).with_assertion(assertion),
        MutationEntry::put(&schema_diff_key(next_ver), &diff.encode()?)
          .with_assertion(Assertion::NotExist),
      ],
    ))
  }

  /// Waits until every live node applied `ver`, or its lease expired.
  pub async fn schema_barrier(
    &self,
    ver: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    self.wait_schema_convergence(ver, budget, abort).await
  }

  async fn wait_schema_convergence(
    &self,
    ver: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    for _ in 0..SCHEMA_WAIT_ROUNDS {
      if abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      let ts = self.backend.tso().await?;
      let now_ms = tso_physical_ms(ts);
      let mut observed = ver;
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(Error::Timeout(kind));
      }
      for lease in self.node_lease_li(ts, budget).await? {
        if lease.is_live(now_ms) && lease.applied_schema_ver < observed {
          observed = lease.applied_schema_ver;
        }
      }
      if observed >= ver {
        return Ok(());
      }
      maybe_yield().await;
    }
    Err(Error::SchemaNotConverged {
      need: ver,
      observed: self.oldest_applied_ver(budget).await?,
    })
  }

  /// Pages through the durable node leases.
  async fn node_lease_li(&self, ts: u64, budget: TimeoutBudget) -> Result<Vec<NodeLease>> {
    let begin = node_lease_prefix();
    let end = strinc(&begin).unwrap_or_else(|| vec![b'u']);
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: NODE_LEASE_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == NODE_LEASE_PAGE as usize;
      for (_, raw) in pair_li {
        match NodeLease::decode(&raw) {
          Ok(lease) => out.push(lease),
          Err(err) => warn!("skipping malformed SYS_NODE_LEASE row: {err}"),
        }
      }
      if !full_page {
        break;
      }
      let mut next = last;
      next.push(0);
      if next >= end {
        break;
      }
      cursor = next;
    }
    Ok(out)
  }

  /// Oldest applied schema version among live nodes, for diagnostics.
  async fn oldest_applied_ver(&self, budget: TimeoutBudget) -> Result<u64> {
    let ts = self.backend.tso().await?;
    Ok(
      self
        .node_lease_li(ts, budget)
        .await?
        .into_iter()
        .map(|lease| lease.applied_schema_ver)
        .min()
        .unwrap_or(0),
    )
  }

  /// Allocates one globally unique GC task identifier.
  async fn next_task_id(
    &self,
    tenant_id: u64,
    db_id: u64,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let raw = self
      .alloc
      .next_gc_task_id(
        TenantId::new(tenant_id),
        DatabaseId::new(db_id),
        tso_physical_ms(ts),
        budget,
      )
      .await?;
    u64::try_from(raw).map_err(|_| Error::InvalidTable("GC task id overflow"))
  }

  /// Drops the cached windows of every auto-increment column of one table.
  fn invalidate_table_auto_id(&self, meta: &TableMeta) {
    let (tenant_id, db_id, table_id) =
      (meta.tenant_id.get(), meta.db_id.get(), meta.table_id.get());
    for col in &meta.column_li {
      if let Ok(key) = AutoIdKey::column(tenant_id, db_id, table_id, col.col_id.get()) {
        self.alloc.invalidate(key);
      }
    }
  }

  /// Removes the durable watermarks of every auto-increment column of one table.
  async fn remove_table_auto_id(&self, meta: &TableMeta, budget: TimeoutBudget) {
    let (tenant_id, db_id, table_id) =
      (meta.tenant_id.get(), meta.db_id.get(), meta.table_id.get());
    for col in &meta.column_li {
      if let Ok(key) = AutoIdKey::column(tenant_id, db_id, table_id, col.col_id.get()) {
        self.alloc.invalidate(key);
        if let Err(err) = self.alloc.remove(key, budget).await {
          warn!(
            "auto-id watermark of table {table_id} column {} stayed: {err}",
            col.col_id.get()
          );
        }
      }
    }
  }

  /// Resets every auto-increment column of one table to restart at one.
  pub async fn restart_identity(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<()> {
    validate_table(meta)?;
    let (tenant_id, db_id, table_id) =
      (meta.tenant_id.get(), meta.db_id.get(), meta.table_id.get());
    for col in &meta.column_li {
      let kind = match col.pg_type {
        SqlType::Int2 => AutoIdKind::Int2,
        SqlType::Int4 => AutoIdKind::Int4,
        _ => AutoIdKind::Int8,
      };
      let key = AutoIdKey::column(tenant_id, db_id, table_id, col.col_id.get())?;
      self.alloc.force_rebase(key, kind, 0, budget).await?;
    }
    Ok(())
  }

  /// Finalises an open task with the real commit timestamp.
  async fn finalise_task(
    &self,
    task: &GcTask,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut finalised = task.clone();
    finalised.drop_ts = commit_ts;
    self
      .gc
      .persist(self.backend.as_ref(), &finalised, budget)
      .await
  }

  /// Publishes an index phase update using snapshot conflict detection so
  /// concurrent `DROP`/`ALTER TABLE` never gets silently overwritten.
  async fn write_table_cas(&self, meta: &mut TableMeta, budget: TimeoutBudget) -> Result<u64> {
    let start_ts = self.backend.tso().await?;
    let (current, ext_li) = read_table_at(
      self.backend.as_ref(),
      (
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      start_ts,
      budget,
    )
    .await?
    .ok_or(Error::TableNotFound(meta.table_id.get()))?;
    if current.phys_table_id != meta.phys_table_id || current.scope_id != meta.scope_id {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the physical table identity",
      ));
    }
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    for index in &meta.index_li {
      for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
        if current.column(*column).is_none() {
          return Err(Error::InvalidTable(
            "an index column was dropped by a concurrent DDL",
          ));
        }
      }
    }
    meta.table_version = current.table_version.saturating_add(1);
    let (ver, mut mutation_li) = self
      .schema_mutation_li(meta, start_ts, SchemaDiffKind::Alter, budget)
      .await?;
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    mutation_li.push(
      MutationEntry::put(&obj, &meta.encode_with_ext(self.catalog_epoch, &ext_li)?)
        .with_assertion(Assertion::Exist),
    );
    let commit_ts =
      commit_mutation_li_at(self.backend.as_ref(), mutation_li, start_ts, budget).await?;
    let abort = detached_abort();
    self.wait_schema_convergence(ver, budget, &abort).await?;
    Ok(commit_ts)
  }

  /// Builds the active job key of one index build.
  pub(crate) fn job_shard(&self, tenant_id: u64) -> u16 {
    shard_of(tenant_id, self.shard_cnt)
  }

  /// Persists one active job row.
  pub(crate) async fn put_job(&self, job: &DdlJob, budget: TimeoutBudget) -> Result<()> {
    let key = active_key(self.job_shard(job.tenant_id), job.job_id, job.tenant_id);
    commit_mutation_li(
      self.backend.as_ref(),
      vec![MutationEntry::put(&key, &job.encode()?)],
      budget,
    )
    .await?;
    Ok(())
  }

  /// Moves one job into the archive prefix.
  pub(crate) async fn archive_job(&self, job: &DdlJob, budget: TimeoutBudget) -> Result<()> {
    let shard = self.job_shard(job.tenant_id);
    let active = active_key(shard, job.job_id, job.tenant_id);
    let archive = archive_key(shard, job.job_id, job.tenant_id);
    let mut terminal = job.clone();
    if !terminal.state.is_terminal() {
      terminal.state = DdlJobState::Done;
    }
    commit_mutation_li(
      self.backend.as_ref(),
      vec![
        MutationEntry::delete(&active),
        MutationEntry::put(&archive, &terminal.encode()?),
      ],
      budget,
    )
    .await?;
    Ok(())
  }
}

/// Moves one index to its next online phase.
pub(crate) fn set_index_state(
  meta: &mut TableMeta,
  index_id: IndexId,
  state: IndexState,
) -> Result<()> {
  let index = meta
    .index_li
    .iter_mut()
    .find(|index| index.index_id == index_id)
    .ok_or(Error::InvalidTable("index is not part of the descriptor"))?;
  index.state = state;
  Ok(())
}

/// Whether two descriptors describe the same index build.
pub(crate) fn same_index_definition(left: &IndexMeta, right: &IndexMeta) -> bool {
  left.index_id == right.index_id
    && left.name == right.name
    && left.pg_oid == right.pg_oid
    && left.key_col_li == right.key_col_li
    && left.key_attr_li == right.key_attr_li
    && left.include_col_li == right.include_col_li
    && left.unique == right.unique
    && left.nulls_not_distinct == right.nulls_not_distinct
    && left.expr_raw == right.expr_raw
    && left.pred_raw == right.pred_raw
}

/// Loads one table descriptor through a fresh point read.
pub async fn load_table<B: KvClient>(
  backend: &B,
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  budget: TimeoutBudget,
) -> Result<Option<TableMeta>> {
  let ts = backend.tso().await?;
  Ok(
    read_table_at(backend, (tenant_id, db_id, schema_id, table_id), ts, budget)
      .await?
      .map(|(meta, _)| meta),
  )
}

/// Reads one table descriptor and its dialect extensions at `ts`.
pub(crate) async fn read_table_at<B: KvClient>(
  backend: &B,
  id: (u64, u64, u64, u64),
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<(TableMeta, TableExtList)>> {
  let (tenant_id, db_id, schema_id, table_id) = id;
  let key = obj_key(tenant_id, db_id, schema_id, table_id);
  let value_li = backend
    .get(GetReq {
      key_li: vec![key],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(crate::INTERNAL_DDL_SOURCE),
    })
    .await?;
  match value_li.into_iter().next().flatten() {
    Some(raw) => Ok(Some(TableMeta::decode_with_ext(&raw)?)),
    None => Ok(None),
  }
}

/// Reads the current descriptor and rejects a missing table.
pub(crate) async fn read_required<B: KvClient>(
  backend: &B,
  meta: &TableMeta,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<(TableMeta, TableExtList)> {
  read_table_at(
    backend,
    (
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    ),
    ts,
    budget,
  )
  .await?
  .ok_or(Error::TableNotFound(meta.table_id.get()))
}

/// Rejects a descriptor that moved its physical identity.
pub(crate) fn validate_same_identity(current: &TableMeta, meta: &TableMeta) -> Result<()> {
  if current.phys_table_id != meta.phys_table_id || current.scope_id != meta.scope_id {
    return Err(Error::InvalidTable(
      "concurrent ddl changed the physical table identity",
    ));
  }
  Ok(())
}

/// Builds the descriptor and reverse-OID mutations of one table.
pub(crate) fn table_pair_li(
  meta: &TableMeta,
  catalog_epoch: u64,
  ext_li: &TableExtList,
) -> Result<Vec<MutationEntry>> {
  let obj = obj_key(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let value = meta.encode_with_ext(catalog_epoch, ext_li)?;
  let mut out = vec![MutationEntry::put(&obj, &value)];
  if meta.pg_oid >= FIRST_USER_OID {
    let oid = oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid);
    let oid_body = oid_value(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    out.push(MutationEntry::put(&oid, &oid_body));
  }
  Ok(out)
}

/// Rejects descriptors the executor cannot publish.
pub(crate) fn validate_table(meta: &TableMeta) -> Result<()> {
  if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
    return Err(Error::InvalidTable(
      "physical table id must be at least 1024",
    ));
  }
  if meta.scope_id == Some(ScopeId(0)) {
    return Err(Error::InvalidTable("Mode A scope id must be non-zero"));
  }
  if meta.pg_oid < FIRST_USER_OID {
    return Err(Error::InvalidTable(
      "pg_oid is reserved for builtin objects",
    ));
  }
  if meta.column_li.iter().any(|column| column.col_id.get() < 1) {
    return Err(Error::InvalidTable("column ids must be at least one"));
  }
  Ok(())
}

/// Whether a bounded write failed because a concurrent writer touched the span.
pub(crate) fn is_retryable_write(error: &Error) -> bool {
  matches!(
    error,
    Error::Kv(KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock)
  )
}

/// Rejects descriptors whose columns are not strictly ascending by id.
pub(crate) fn validate_column_li(meta: &TableMeta) -> Result<()> {
  let mut previous = 0_u32;
  for column in &meta.column_li {
    let id = column.col_id.get();
    if id <= previous {
      return Err(Error::InvalidTable("column ids must be strictly ascending"));
    }
    previous = id;
  }
  Ok(())
}

/// Converts the catalog index identifiers into the signed width keys use.
fn index_id_li(meta: &TableMeta) -> Result<Vec<i64>> {
  meta
    .index_li
    .iter()
    .map(|index| {
      i64::try_from(index.index_id.get()).map_err(|_| Error::InvalidTable("index id overflows"))
    })
    .collect()
}

/// Ranges of every secondary index of one Mode A scope.
pub(crate) fn index_range_li(meta: &TableMeta, scope: ScopeId) -> Result<Vec<KeyRange>> {
  Ok(
    index_id_li(meta)?
      .into_iter()
      .map(|index_id| index_scope_range(meta.phys_table_id, index_id, Some(scope)))
      .collect(),
  )
}

/// Re-uses the row decoder to distinguish an absent column from SQL `NULL`.
pub(crate) fn row_has_column(raw: &[u8], col_id: ColId) -> Result<bool> {
  let row = RowV2::parse(raw).map_err(|err| Error::Kv(KvError::Tuple(err)))?;
  let id = i64::from(col_id.get());
  Ok(row.get(id).is_ok_and(|value| value.is_some()) || row.is_null(id))
}

/// Decodes one row through the dense column-type lookup table.
pub(crate) fn decode_projected(
  store: &anydb_store::TableStore,
  raw: &[u8],
  projection: &[ColId],
) -> Result<Vec<(ColId, anydb_base::OwnedDatum)>> {
  Ok(decode_row(raw, projection, store.meta())?)
}

/// Smallest key strictly above `key`.
pub(crate) fn successor(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len().saturating_add(1));
  out.extend_from_slice(key);
  out.push(0);
  out
}
