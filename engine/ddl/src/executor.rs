//! Online DDL executor.
//!
//! `TRUNCATE` and `DROP` swap or detach catalog state in one catalog
//! transaction and only enqueue the orphaned ranges, so their cost is `O(1)`
//! in table size. Flashback keeps shared-Region tables on a stale read plus a
//! transactional diff and reserves the Region-level hook for isolated tables.

use core::cmp::Ordering;
use std::{mem::take, rc::Rc, time::Instant};

use anydb_autoid::{AutoIdCfg, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, IndexId, KeyRange, OwnedDatum, ScopeId, TableId, TenantId, TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, IndexMeta, IndexState, TableMeta,
  gc_task_key, obj_key, oid_key, oid_value,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{TableStore, decode_row, encode_row, index_scope_range, row_scope_range};
use hio::maybe_yield;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt, hash64};

use crate::{
  error::{Error, Result},
  gc::{GcQueue, physical_range_li, range_pair, scope_range_li},
  job::{
    DEFAULT_DDL_SHARD_CNT, DdlJob, DdlJobState, DdlKind, commit_mutation_li, commit_mutation_li_at,
    put_job, shard_of,
  },
};

/// Maximum keys loaded per snapshot page during chunked flashback.
const FLASHBACK_SCAN_PAGE: u32 = 1_024;
/// Maximum mutations buffered in one chunked flashback transaction.
const FLASHBACK_WRITE_BATCH: usize = 512;

/// One half-open logical range handed to a backfill scan task.
type BackfillRange = (Vec<u8>, Vec<u8>);

/// Logical byte counters a DDL commit must reset immediately.
///
/// A drop or truncate makes the old row and index bytes unreachable in the
/// same commit that detaches the catalog row, so the usage compactor can
/// subtract them without waiting for its next drift correction.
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
pub trait RegionFlashbackHook {
  /// Freezes the Region and kills conflicting locks.
  fn prepare(&mut self, phys_table_id: i64, target_ts: u64) -> Result<()>;

  /// Runs the Region flashback.
  fn flashback(&mut self, phys_table_id: i64, target_ts: u64) -> Result<()>;
}

/// DDL executor bound to one TiKV backend and one identity shard.
pub struct DdlExecutor<B: KvClient> {
  backend: Rc<B>,
  alloc: SysIdAllocator<TiKvAutoIdStore<B>>,
  catalog_epoch: u64,
  gc: GcQueue,
}

impl<B: KvClient> DdlExecutor<B> {
  /// Creates an executor.
  pub fn new(backend: B, _shard_id: u16, catalog_epoch: u64) -> Result<Self> {
    let backend = Rc::new(backend);
    Ok(Self {
      alloc: SysIdAllocator::new(
        TiKvAutoIdStore::new(Rc::clone(&backend)),
        AutoIdCfg::default(),
      )?,
      backend,
      catalog_epoch,
      gc: GcQueue::new(),
    })
  }

  /// Borrows the storage backend.
  #[inline]
  pub fn backend(&self) -> &B {
    self.backend.as_ref()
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

  /// Publishes one table descriptor and its reverse OID row atomically.
  pub async fn create_table(&self, meta: &TableMeta) -> Result<DdlOutcome> {
    validate_table(meta)?;
    let pair_li = table_pair_li(meta, self.catalog_epoch)?;
    let commit_ts =
      commit_mutation_li(self.backend.as_ref(), pair_li, TimeoutBudget::empty()).await?;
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
  ///
  /// Mode B allocates a new physical table id; Mode A advances the scope. The
  /// old ranges are queued durably in `SYS_GC_TASK` and stay readable until the
  /// safe point passes, so in-flight snapshots never lose rows.
  pub async fn truncate_table(&mut self, meta: &TableMeta) -> Result<DdlOutcome> {
    validate_table(meta)?;
    let index_id_li = index_id_li(meta)?;
    let start_ts = self.backend.tso().await?;
    let current = read_table_at(
      self.backend.as_ref(),
      (
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?;
    let assertion = match current {
      Some(current) => {
        if current.phys_table_id != meta.phys_table_id
          || current.scope_id != meta.scope_id
          || current.table_version != meta.table_version
        {
          return Err(Error::InvalidTable(
            "concurrent ddl changed the table descriptor",
          ));
        }
        Assertion::Exist
      }
      None => Assertion::NotExist,
    };
    let mut next = meta.clone();
    next.table_version = next.table_version.saturating_add(1);
    let (old_phys, new_phys, old_scope, new_scope, range_li) = match meta.scope_id {
      Some(scope) => {
        let new_scope_id = self.alloc.next_scope_id(0).await?;
        next.scope_id = Some(new_scope_id);
        (
          meta.phys_table_id,
          meta.phys_table_id,
          Some(scope.get()),
          Some(new_scope_id.get()),
          scope_range_li(meta.phys_table_id, scope.get(), &index_id_li),
        )
      }
      None => {
        let new_phys_id = self.alloc.next_phys_table_id(0).await?;
        next.phys_table_id = new_phys_id;
        (
          meta.phys_table_id,
          new_phys_id,
          None,
          None,
          physical_range_li(meta.phys_table_id, &index_id_li),
        )
      }
    };
    let mut task = self.gc.prepare_task(
      meta.tenant_id.get(),
      start_ts.saturating_add(1),
      old_phys,
      old_scope,
      range_li,
    )?;
    let task_id = task.task_id;
    let obj = obj_key(
      next.tenant_id.get(),
      next.db_id.get(),
      next.schema_id.get(),
      next.table_id.get(),
    );
    let obj_val = next.encode(self.catalog_epoch)?;
    let gc_key = gc_task_key(meta.tenant_id.get(), task_id);
    let gc_val = task.encode()?;
    let commit_ts = commit_mutation_li_at(
      self.backend.as_ref(),
      vec![
        MutationEntry::put(&obj, &obj_val).with_assertion(assertion),
        MutationEntry::put(&gc_key, &gc_val).with_assertion(Assertion::NotExist),
      ],
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?;
    task.drop_ts = commit_ts;
    self.gc.record_persisted(task);
    Ok(DdlOutcome {
      commit_ts,
      table_version: next.table_version,
      old_phys_table_id: old_phys,
      new_phys_table_id: Some(new_phys),
      old_scope_id: old_scope,
      new_scope_id: new_scope,
      gc_task_id: Some(task_id),
      reset_byte_li: vec![ResetTableByte::for_table(meta)],
    })
  }

  /// Detaches one table descriptor and durably queues every one of its ranges.
  pub async fn drop_table(&mut self, meta: &TableMeta) -> Result<DdlOutcome> {
    validate_table(meta)?;
    let index_id_li = index_id_li(meta)?;
    let start_ts = self.backend.tso().await?;
    let current = read_table_at(
      self.backend.as_ref(),
      (
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?;
    if let Some(current) = &current
      && (current.phys_table_id != meta.phys_table_id
        || current.scope_id != meta.scope_id
        || current.table_version != meta.table_version)
    {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let oid = oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid);
    let range_li = match meta.scope_id {
      Some(scope) => scope_range_li(meta.phys_table_id, scope.get(), &index_id_li),
      None => physical_range_li(meta.phys_table_id, &index_id_li),
    };
    let mut task = self.gc.prepare_task(
      meta.tenant_id.get(),
      start_ts.saturating_add(1),
      meta.phys_table_id,
      meta.scope_id.map(ScopeId::get),
      range_li,
    )?;
    let task_id = task.task_id;
    let gc_key = gc_task_key(meta.tenant_id.get(), task_id);
    let gc_val = task.encode()?;
    let obj_mutation = if current.is_some() {
      MutationEntry::delete(&obj).with_assertion(Assertion::Exist)
    } else {
      MutationEntry::delete(&obj)
    };
    let mutation_li = vec![
      obj_mutation,
      MutationEntry::delete(&oid),
      MutationEntry::put(&gc_key, &gc_val).with_assertion(Assertion::NotExist),
    ];
    let commit_ts = commit_mutation_li_at(
      self.backend.as_ref(),
      mutation_li,
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?;
    task.drop_ts = commit_ts;
    self.gc.record_persisted(task);
    Ok(DdlOutcome {
      commit_ts,
      table_version: meta.table_version,
      old_phys_table_id: meta.phys_table_id,
      new_phys_table_id: None,
      old_scope_id: meta.scope_id.map(ScopeId::get),
      new_scope_id: None,
      gc_task_id: Some(task_id),
      reset_byte_li: vec![ResetTableByte::for_table(meta)],
    })
  }

  /// Publishes a changed descriptor without changing the physical identity.
  ///
  /// `ALTER TABLE` must not move rows, so a descriptor that changes
  /// `phys_table_id` or `scope_id` is rejected; those transitions belong to
  /// [`Self::truncate_table`]. The table version is raised when the caller did
  /// not already do so, which keeps catalog invalidation monotonic.
  pub async fn alter_table(&self, meta: &TableMeta) -> Result<DdlOutcome> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    // Read and prewrite at the same snapshot timestamp: a concurrent ALTER
    // that commits in between then surfaces as a conflict instead of being
    // silently overwritten by this stale descriptor.
    let start_ts = self.backend.tso().await?;
    let current = read_table_at(
      self.backend.as_ref(),
      (
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or(Error::TableNotFound(meta.table_id.get()))?;
    if current.phys_table_id != meta.phys_table_id || current.scope_id != meta.scope_id {
      return Err(Error::InvalidTable(
        "alter cannot change the physical table identity",
      ));
    }
    let mut next = meta.clone();
    if next.table_version <= current.table_version {
      next.table_version = current.table_version.saturating_add(1);
    }
    let pair_li = table_pair_li(&next, self.catalog_epoch)?;
    let commit_ts = commit_mutation_li_at(
      self.backend.as_ref(),
      pair_li,
      start_ts,
      TimeoutBudget::empty(),
    )
    .await?;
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

  /// Builds one secondary index online through the four forward-only phases.
  ///
  /// The descriptor moves `Absent -> DeleteOnly -> WriteOnly -> WriteReorg ->
  /// Public`. Writes maintain the index from `WriteOnly` on, the snapshot
  /// backfill runs while it is `WriteReorg`, and only `Public` is visible to
  /// the optimizer. Every phase and its backfill progress are recorded in
  /// `SYS_DDL_JOB`, so a crashed worker can resume from the catalog state.
  pub async fn create_index(
    &mut self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    budget: TimeoutBudget,
  ) -> Result<CreateIndexReport> {
    validate_table(meta)?;
    validate_column_li(meta)?;
    if batch == 0 {
      return Err(Error::InvalidTable("backfill batch must be non-zero"));
    }
    if let Some(existing) = meta.index(index.index_id) {
      if existing.state.is_public() {
        return Err(Error::InvalidTable("index already exists"));
      }
      // A crashed build leaves a non-public entry behind. Resuming from its
      // catalog state is only safe for the same definition.
      if !same_index_definition(existing, &index) {
        return Err(Error::InvalidTable(
          "index definition differs from the in-progress build",
        ));
      }
    }
    if meta.column(handle_col).is_none() {
      return Err(Error::InvalidTable(
        "handle column is not part of the table",
      ));
    }
    let shard = shard_of(meta.tenant_id.get(), DEFAULT_DDL_SHARD_CNT);
    let mut job = DdlJob::new(
      index_job_id(meta, index.index_id),
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
      DdlKind::CreateIndex,
    );
    job.payload = index.index_id.get().to_be_bytes().to_vec();
    job.state = DdlJobState::Running;
    put_job(self.backend.as_ref(), &job, budget).await?;
    match self
      .create_index_phase(meta, index, handle_col, batch, budget)
      .await
    {
      Ok(mut report) => {
        job.state = DdlJobState::Done;
        put_job(self.backend.as_ref(), &job, budget).await?;
        report.job_id = job.job_id;
        report.shard = shard;
        Ok(report)
      }
      Err(err) => {
        job.state = DdlJobState::Failed;
        put_job(self.backend.as_ref(), &job, budget).await.ok();
        Err(err)
      }
    }
  }

  /// Runs the phase transitions after the job row is durable.
  async fn create_index_phase(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    budget: TimeoutBudget,
  ) -> Result<CreateIndexReport> {
    let mut next = meta.clone();
    let index_id = index.index_id;
    let mut state = match next.index(index_id) {
      Some(existing) if existing.state == IndexState::Absent => {
        set_index_state(&mut next, index_id, IndexState::DeleteOnly)?;
        self.write_table_cas(&mut next, true, budget).await?;
        IndexState::DeleteOnly
      }
      Some(existing) => existing.state,
      None => {
        // `Absent -> DeleteOnly`: old rows may still surface the index, but
        // new writes only remove entries.
        let mut fresh = index;
        fresh.state = IndexState::DeleteOnly;
        next.index_li.push(fresh);
        self.write_table_cas(&mut next, true, budget).await?;
        IndexState::DeleteOnly
      }
    };

    // `DeleteOnly -> WriteOnly`: new writes start maintaining the index.
    if state == IndexState::DeleteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteOnly)?;
      self.write_table_cas(&mut next, false, budget).await?;
      state = IndexState::WriteOnly;
    }

    // `WriteOnly -> WriteReorg`: historical rows are backfilled in bounded
    // transactions while concurrent DML keeps the new writes consistent.
    if state == IndexState::WriteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteReorg)?;
      self.write_table_cas(&mut next, false, budget).await?;
      state = IndexState::WriteReorg;
    }
    if state != IndexState::WriteReorg {
      return Err(Error::InvalidTable("index is not in an online-build state"));
    }
    let reorg_index = next
      .index(index_id)
      .ok_or(Error::InvalidTable("index disappeared from the descriptor"))?
      .clone();
    let backfilled_n = self
      .backfill_index(&next, &reorg_index, handle_col, batch, budget)
      .await?;

    // `WriteReorg -> Public`: the optimizer may now use the index.
    set_index_state(&mut next, index_id, IndexState::Public)?;
    let commit_ts = self.write_table_cas(&mut next, false, budget).await?;
    Ok(CreateIndexReport {
      meta: next,
      commit_ts,
      backfilled_n,
      job_id: 0,
      shard: 0,
    })
  }

  /// Backfills every row of one table into one index in bounded transactions.
  async fn backfill_index(
    &self,
    meta: &TableMeta,
    index: &IndexMeta,
    handle_col: ColId,
    batch: u32,
    budget: TimeoutBudget,
  ) -> Result<usize> {
    let store = TableStore::new(meta.clone(), handle_col)?;
    let prefix = store.row_prefix();
    let range = store.row_range();
    let (begin, end) = range_pair(&range);
    let projection = store.full_projection();
    let mut scanned = 0_usize;
    for (task_begin, task_end) in self.backfill_task_li(&begin, &end) {
      let mut cursor = task_begin;
      let mut effective = batch;
      let mut unit_retry = 0_u8;
      loop {
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let ts = self.backend.tso().await?;
        let used = effective;
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: cursor.clone(),
            end: task_end.clone(),
            limit: used,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: LocalHipStr::from("internal_ddl"),
            budget,
            now: Instant::now(),
          })
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let mut mutation_li = Vec::with_capacity(pair_li.len());
        let mut seen_key_li = if index.unique {
          Some(HashSet::with_capacity(pair_li.len()))
        } else {
          None
        };
        let mut last_key = None;
        for (key, raw) in &pair_li {
          let pk_tuple = key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::InvalidTable(
              "scanned row key escaped the table prefix",
            ))?;
          let value_li = store.decode(raw, &projection)?;
          if let Some(write) = store.index_backfill_write(index, pk_tuple, value_li)? {
            if let Some(seen) = seen_key_li.as_mut()
              && write.value.is_some()
              && !seen.insert(write.key.clone())
            {
              return Err(Error::InvalidTable(
                "duplicate key in unique index backfill",
              ));
            }
            mutation_li.push(match write.value {
              Some(value) => MutationEntry::put(&write.key, &value),
              None => MutationEntry::delete(&write.key),
            });
          }
          last_key = Some(key.clone());
        }
        match commit_mutation_li_at(self.backend.as_ref(), mutation_li, ts, budget).await {
          Ok(_) => {
            scanned = scanned.saturating_add(pair_li.len());
            effective = used.saturating_mul(2).min(batch);
            unit_retry = 0;
          }
          Err(err) if is_retryable_write(&err) && (effective > 1 || unit_retry < 4) => {
            if effective > 1 {
              effective = (effective / 2).max(1);
            } else {
              unit_retry = unit_retry.saturating_add(1);
            }
            maybe_yield().await;
            continue;
          }
          Err(err) => return Err(err),
        }
        if pair_li.len() < used as usize {
          break;
        }
        let Some(last) = last_key else {
          break;
        };
        let mut next_begin = last;
        next_begin.push(0);
        if !task_end.is_empty() && next_begin >= task_end {
          break;
        }
        cursor = next_begin;
        maybe_yield().await;
      }
    }
    Ok(scanned)
  }

  /// Adds a column without rewriting existing rows.
  ///
  /// A constant default is stored on the column and read back by the row
  /// decoder. A volatile default clears `default_val` and returns a backfill
  /// job that a worker runs in bounded batches.
  pub async fn add_column(
    &mut self,
    meta: &TableMeta,
    column: ColumnMeta,
    volatile: bool,
    handle_col: ColId,
  ) -> Result<AddColumnReport> {
    validate_table(meta)?;
    if meta.column(column.col_id).is_some() {
      return Err(Error::InvalidTable("column already exists"));
    }
    let mut next = meta.clone();
    next.table_version = next.table_version.saturating_add(1);
    let mut column = column;
    if volatile {
      column.default_val = None;
    }
    next.column_li.push(column.clone());
    next.column_li.sort_by_key(|item| item.col_id.get());
    let commit_ts = self.write_table(&next).await?;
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

  /// Rewrites one column of every existing row in bounded batches.
  pub async fn run_backfill<F>(
    &self,
    job: &BackfillJob,
    batch: u32,
    budget: TimeoutBudget,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize) -> OwnedDatum,
  {
    if batch == 0 {
      return Err(Error::InvalidTable("backfill batch must be non-zero"));
    }
    let store = TableStore::new(job.table.clone(), job.handle_col)?;
    let range = store.row_range();
    let (begin, end) = range_pair(&range);
    let projection = store.full_projection();
    let mut scanned = 0_usize;
    // One scan task per cached region keeps every RPC bounded and lets the
    // scheduler interleave the tasks of a large table.
    for (task_begin, task_end) in self.backfill_task_li(&begin, &end) {
      let mut cursor = task_begin;
      let mut effective = batch;
      loop {
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let now = Instant::now();
        let ts = self.backend.tso().await?;
        let used = effective;
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: cursor.clone(),
            end: task_end.clone(),
            limit: used,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: LocalHipStr::from("internal_ddl"),
            budget,
            now,
          })
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let base = scanned;
        let mut mutation_li = Vec::with_capacity(pair_li.len());
        let mut last_key = None;
        for (offset, (key, raw)) in pair_li.iter().enumerate() {
          let mut value_li = decode_row(raw, &projection, &job.table)?;
          value_li.retain(|(col_id, _)| *col_id != job.column.col_id);
          value_li.push((job.column.col_id, next_value(base.saturating_add(offset))));
          value_li.sort_by_key(|(col_id, _)| col_id.get());
          let new_raw = encode_row(&value_li)?;
          mutation_li.push(MutationEntry::put(key, &new_raw));
          last_key = Some(key.clone());
        }
        match commit_mutation_li_at(self.backend.as_ref(), mutation_li, ts, budget).await {
          Ok(_) => {
            scanned = scanned.saturating_add(pair_li.len());
            effective = used.saturating_mul(2).min(batch);
          }
          Err(err) if effective > 1 && is_retryable_write(&err) => {
            // A concurrent DML touched the range between the snapshot scan and
            // the prewrite; retrying with a smaller batch reduces the window.
            effective = (effective / 2).max(1);
            maybe_yield().await;
            continue;
          }
          Err(err) => return Err(err),
        }
        if pair_li.len() < used as usize {
          break;
        }
        let Some(last) = last_key else {
          break;
        };
        // The immediate successor of a full key is the key plus a zero byte;
        // this never skips a longer common handle the way a prefix successor
        // would, and the batch already rewrote `last` itself.
        let mut next_begin = last;
        next_begin.push(0);
        if !task_end.is_empty() && next_begin >= task_end {
          break;
        }
        cursor = next_begin;
        maybe_yield().await;
      }
    }
    Ok(scanned)
  }

  /// Splits the backfill span along the local region cache.
  ///
  /// A cold cache falls back to one task covering the whole span; the storage
  /// layer then splits it internally.
  fn backfill_task_li(&self, begin: &[u8], end: &[u8]) -> Vec<BackfillRange> {
    let codec = self.backend.keyspace();
    // The region cache and PD speak physical keys, while `ScanReq` carries
    // logical ones, so pack the span before routing and unpack every boundary
    // before the scan.
    let physical = codec.pack_range(begin, end);
    let route_li = self.backend.route(&physical.start, &physical.end);
    if route_li.is_empty() {
      return vec![(begin.to_vec(), end.to_vec())];
    }
    let mut out = Vec::with_capacity(route_li.len());
    for route in route_li {
      let Ok(raw_start) = codec.strip_key(&route.start) else {
        continue;
      };
      let logical_end = if route.end.is_empty() || route.end.as_slice() >= codec.end_key() {
        end.to_vec()
      } else {
        match codec.strip_key(&route.end) {
          Ok(raw) if !raw.is_empty() => raw.to_vec(),
          _ => end.to_vec(),
        }
      };
      let logical_start = raw_start.to_vec();
      if logical_start < logical_end {
        out.push((logical_start, logical_end));
      }
    }
    if out.is_empty() {
      vec![(begin.to_vec(), end.to_vec())]
    } else {
      out
    }
  }

  /// Restores one shared (Mode A) table with a stale read and chunked diffs.
  ///
  /// Uses [`GcQueue::last_safe_point`] when no explicit safe point is given.
  pub async fn flashback_shared(
    &self,
    meta: &TableMeta,
    target_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<FlashbackOutcome> {
    self
      .flashback_shared_at(meta, target_ts, self.gc.last_safe_point(), budget)
      .await
  }

  /// Restores one shared (Mode A) table after verifying `target_ts >= gc_safe_point`.
  ///
  /// The Region is never frozen, so other tenants sharing the same physical
  /// table keep serving reads and writes. Snapshot diffs stream in bounded key
  /// pages and commit in bounded batches.
  pub async fn flashback_shared_at(
    &self,
    meta: &TableMeta,
    target_ts: u64,
    gc_safe_point: u64,
    budget: TimeoutBudget,
  ) -> Result<FlashbackOutcome> {
    let scope = meta.scope_id.ok_or(Error::FlashbackRejected(
      "shared flashback requires a Mode A table",
    ))?;
    if target_ts < gc_safe_point {
      return Err(Error::FlashbackRejected(
        "target timestamp is below the GC safe point",
      ));
    }
    let current_ts = self.backend.tso().await?;
    let mut range_li = vec![row_scope_range(meta.phys_table_id, Some(scope))];
    // Secondary indexes live outside the row range; scan and restore both in
    // bounded chunks.
    range_li.extend(index_range_li(meta, scope)?);
    let mut batch_state = FlashbackBatchState {
      batch: Vec::new(),
      flushed_any: false,
      last_commit_ts: current_ts,
      current_ts,
      budget,
    };
    let mut applied_n = 0;
    let mut deleted_n = 0;
    for range in &range_li {
      let (range_applied, range_deleted) = self
        .diff_snapshot_chunked(range, target_ts, &mut batch_state)
        .await?;
      applied_n += range_applied;
      deleted_n += range_deleted;
    }
    if !batch_state.batch.is_empty() {
      batch_state.flush(self.backend.as_ref()).await?;
    }
    Ok(FlashbackOutcome {
      applied_n,
      deleted_n,
      isolated: false,
      commit_ts: batch_state.last_commit_ts,
    })
  }

  /// Streams one key range page-by-page at `target_ts` vs `current_ts`,
  /// flushing diffs in bounded batches so memory stays proportional to one page.
  async fn diff_snapshot_chunked(
    &self,
    range: &KeyRange,
    target_ts: u64,
    state: &mut FlashbackBatchState,
  ) -> Result<(usize, usize)> {
    let (mut cursor, end) = range_pair(range);
    let mut applied_n = 0;
    let mut deleted_n = 0;
    loop {
      let stale_li = self
        .scan_at_limit(&cursor, &end, target_ts, ReadMode::StaleRead, state.budget)
        .await?;
      let current_li = self
        .scan_at_limit(
          &cursor,
          &end,
          state.current_ts,
          ReadMode::Leader,
          state.budget,
        )
        .await?;
      let page_cap = match (
        stale_li.len() >= FLASHBACK_SCAN_PAGE as usize,
        current_li.len() >= FLASHBACK_SCAN_PAGE as usize,
      ) {
        (true, true) => stale_li
          .last()
          .map(|(k, _)| k.clone())
          .zip(current_li.last().map(|(k, _)| k.clone()))
          .map(|(a, b)| a.min(b)),
        (true, false) => stale_li.last().map(|(k, _)| k.clone()),
        (false, true) => current_li.last().map(|(k, _)| k.clone()),
        (false, false) => None,
      };
      let mut s_idx = 0;
      let mut c_idx = 0;
      let in_page = |key: &[u8]| page_cap.as_ref().is_none_or(|cap| key <= cap.as_slice());
      while s_idx < stale_li.len() || c_idx < current_li.len() {
        let s_entry = stale_li.get(s_idx).filter(|(k, _)| in_page(k));
        let c_entry = current_li.get(c_idx).filter(|(k, _)| in_page(k));
        match (s_entry, c_entry) {
          (Some((sk, sv)), Some((ck, cv))) => match sk.cmp(ck) {
            Ordering::Equal => {
              if sv != cv {
                state.batch.push(MutationEntry::put(sk, sv));
                applied_n += 1;
              }
              s_idx += 1;
              c_idx += 1;
            }
            Ordering::Less => {
              state.batch.push(MutationEntry::put(sk, sv));
              applied_n += 1;
              s_idx += 1;
            }
            Ordering::Greater => {
              state.batch.push(MutationEntry::delete(ck));
              deleted_n += 1;
              c_idx += 1;
            }
          },
          (Some((sk, sv)), None) => {
            state.batch.push(MutationEntry::put(sk, sv));
            applied_n += 1;
            s_idx += 1;
          }
          (None, Some((ck, _))) => {
            state.batch.push(MutationEntry::delete(ck));
            deleted_n += 1;
            c_idx += 1;
          }
          (None, None) => break,
        }
        if state.batch.len() >= FLASHBACK_WRITE_BATCH {
          state.flush(self.backend.as_ref()).await?;
        }
      }
      let Some(mut next) = page_cap else {
        break;
      };
      next.push(0);
      if !end.is_empty() && next >= end {
        break;
      }
      cursor = next;
    }
    Ok((applied_n, deleted_n))
  }

  /// Scans at most `FLASHBACK_SCAN_PAGE` pairs in `[begin, end)` at an explicit timestamp.
  async fn scan_at_limit(
    &self,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    mode: ReadMode,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin: begin.to_vec(),
          end: end.to_vec(),
          limit: FLASHBACK_SCAN_PAGE,
          ts,
          mode,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: LocalHipStr::from("internal_ddl"),
          budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Restores one isolated physical table through the Region-level hook.
  ///
  /// The caller must be an administrator and the target must still be inside
  /// the GC window; a shared table is rejected because freezing its Region
  /// would break every co-located tenant.
  pub async fn flashback_isolated<H: RegionFlashbackHook>(
    &self,
    meta: &TableMeta,
    target_ts: u64,
    gc_safe_point: u64,
    authorized: bool,
    hook: &mut H,
  ) -> Result<FlashbackOutcome> {
    if meta.scope_id.is_some() {
      return Err(Error::FlashbackRejected(
        "shared table must use stale-read flashback",
      ));
    }
    if meta.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::FlashbackRejected("reserved physical table"));
    }
    if !authorized {
      return Err(Error::FlashbackRejected(
        "administrator authorization required",
      ));
    }
    if target_ts < gc_safe_point {
      return Err(Error::FlashbackRejected(
        "target timestamp is below the GC safe point",
      ));
    }
    hook.prepare(meta.phys_table_id, target_ts)?;
    hook.flashback(meta.phys_table_id, target_ts)?;
    Ok(FlashbackOutcome {
      isolated: true,
      ..FlashbackOutcome::default()
    })
  }

  /// Publishes an index phase update using snapshot conflict detection so
  /// concurrent `DROP`/`ALTER TABLE` never gets silently overwritten.
  async fn write_table_cas(
    &self,
    meta: &mut TableMeta,
    allow_unseeded: bool,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let start_ts = self.backend.tso().await?;
    let current = read_table_at(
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
    .await?;
    let assertion = match current {
      Some(current) => {
        if current.phys_table_id != meta.phys_table_id || current.scope_id != meta.scope_id {
          return Err(Error::InvalidTable(
            "concurrent ddl changed the physical table identity",
          ));
        }
        meta.table_version = current
          .table_version
          .max(meta.table_version)
          .saturating_add(1);
        Assertion::Exist
      }
      None if allow_unseeded => {
        meta.table_version = meta.table_version.saturating_add(1);
        Assertion::NotExist
      }
      None => return Err(Error::TableNotFound(meta.table_id.get())),
    };
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let value = meta.encode(self.catalog_epoch)?;
    commit_mutation_li_at(
      self.backend.as_ref(),
      vec![MutationEntry::put(&obj, &value).with_assertion(assertion)],
      start_ts,
      budget,
    )
    .await
  }

  /// Publishes a descriptor without touching its reverse OID row.
  async fn write_table(&self, meta: &TableMeta) -> Result<u64> {
    self.write_table_at(meta, TimeoutBudget::empty()).await
  }

  /// Publishes a descriptor under an explicit statement budget.
  async fn write_table_at(&self, meta: &TableMeta, budget: TimeoutBudget) -> Result<u64> {
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let value = meta.encode(self.catalog_epoch)?;
    commit_mutation_li(
      self.backend.as_ref(),
      vec![MutationEntry::put(&obj, &value)],
      budget,
    )
    .await
  }
}

/// Moves one index to its next online phase and bumps the table version.
fn set_index_state(meta: &mut TableMeta, index_id: IndexId, state: IndexState) -> Result<()> {
  let index = meta
    .index_li
    .iter_mut()
    .find(|index| index.index_id == index_id)
    .ok_or(Error::InvalidTable("index is not part of the descriptor"))?;
  index.state = state;
  meta.table_version = meta.table_version.saturating_add(1);
  Ok(())
}

/// Whether two descriptors describe the same index build.
fn same_index_definition(left: &IndexMeta, right: &IndexMeta) -> bool {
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

/// Deterministic job identifier of one index build.
fn index_job_id(meta: &TableMeta, index_id: IndexId) -> u64 {
  let mut raw = [0_u8; 32];
  raw[..8].copy_from_slice(&meta.db_id.get().to_be_bytes());
  raw[8..16].copy_from_slice(&meta.schema_id.get().to_be_bytes());
  raw[16..24].copy_from_slice(&meta.table_id.get().to_be_bytes());
  raw[24..].copy_from_slice(&index_id.get().to_be_bytes());
  hash64(&raw)
}

/// Loads one table descriptor through a fresh point read.
pub async fn load_table<B: KvClient>(
  backend: &B,
  tenant_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
) -> Result<Option<TableMeta>> {
  let ts = backend.tso().await?;
  read_table_at(
    backend,
    (tenant_id, db_id, schema_id, table_id),
    ts,
    TimeoutBudget::empty(),
  )
  .await
}

/// Reads one table descriptor at an explicit snapshot timestamp.
async fn read_table_at<B: KvClient>(
  backend: &B,
  id: (u64, u64, u64, u64),
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<TableMeta>> {
  let (tenant_id, db_id, schema_id, table_id) = id;
  let key = obj_key(tenant_id, db_id, schema_id, table_id);
  let value_li = backend
    .get(GetReq {
      key_li: vec![key],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_ddl".into()),
    })
    .await?;
  match value_li.into_iter().next().flatten() {
    Some(raw) => Ok(Some(TableMeta::decode(&raw)?)),
    None => Ok(None),
  }
}

/// Builds the descriptor and reverse-OID mutations of one table.
fn table_pair_li(meta: &TableMeta, catalog_epoch: u64) -> Result<Vec<MutationEntry>> {
  let obj = obj_key(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  let value = meta.encode(catalog_epoch)?;
  let oid = oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid);
  let oid_body = oid_value(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.schema_id.get(),
    meta.table_id.get(),
  );
  Ok(vec![
    MutationEntry::put(&obj, &value),
    MutationEntry::put(&oid, &oid_body),
  ])
}

/// Rejects descriptors the executor cannot publish.
fn validate_table(meta: &TableMeta) -> Result<()> {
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
fn is_retryable_write(error: &Error) -> bool {
  matches!(
    error,
    Error::Kv(KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock)
  )
}

/// Rejects descriptors whose columns are not strictly ascending by id.
///
/// The row checksum pass looks columns up by binary search, so a malformed
/// order would silently stop validating checksums.
fn validate_column_li(meta: &TableMeta) -> Result<()> {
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
fn index_range_li(meta: &TableMeta, scope: ScopeId) -> Result<Vec<KeyRange>> {
  Ok(
    index_id_li(meta)?
      .into_iter()
      .map(|index_id| index_scope_range(meta.phys_table_id, index_id, Some(scope)))
      .collect(),
  )
}

/// Bounded commit accumulator for streaming chunked flashback diffs.
struct FlashbackBatchState {
  batch: Vec<MutationEntry>,
  flushed_any: bool,
  last_commit_ts: u64,
  current_ts: u64,
  budget: TimeoutBudget,
}

impl FlashbackBatchState {
  async fn flush<B: KvClient>(&mut self, backend: &B) -> Result<()> {
    let flush_batch = take(&mut self.batch);
    self.last_commit_ts = if self.flushed_any {
      commit_mutation_li(backend, flush_batch, self.budget).await?
    } else {
      commit_mutation_li_at(backend, flush_batch, self.current_ts, self.budget).await?
    };
    self.flushed_any = true;
    Ok(())
  }
}
