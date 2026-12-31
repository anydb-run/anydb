//! Online column lifecycle: `DROP COLUMN` and durable `ADD COLUMN` job
//! lookup/abort/batch-publish helpers.

use anydb_autoid::AutoIdKey;
use anydb_base::{ColId, TimeoutBudget, hlc_to_tso_u64};
use anydb_catalog::{
  CatalogMutation, SchemaDiffKind, SchemaState, TableExtList, TableMeta, obj_key,
};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_spi_type::DeadlineMs;
use hio_sync::AbortToken;

use super::{
  DdlCall, DdlExecutor, DropColumnReport,
  column::{expr_references_column, set_column_state},
  validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result},
  job::{DdlJob, DdlJobState, DdlKind, DdlQueue, TableLease, active_key, add_col_ptr_key},
};

impl<B: KvStore> DdlExecutor<B> {
  /// Validates an in-place type change before the caller bumps the table version.
  ///
  /// Read the current descriptor and scheduler row with ordinary reads in the
  /// same transaction that writes the returned delete, descriptor and rows.
  /// Do not take an exclusive lock on the scheduler key: that would advance
  /// its write-conflict baseline past the version checked here. Staged column
  /// jobs still require the leased batch publication path.
  pub fn prepare_type_change(
    current: &TableMeta,
    next: &TableMeta,
    lease_raw: Option<&[u8]>,
    start_ts: u64,
  ) -> Result<CatalogMutation> {
    validate_table(next)?;
    validate_same_identity(current, next)?;
    if current.org_id != next.org_id
      || current.db_id != next.db_id
      || current.schema_id != next.schema_id
      || current.table_id != next.table_id
      || current.pg_oid != next.pg_oid
      || current.table_version != next.table_version
    {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    validate_column_li(next)?;
    if current.column_li.len() > next.column_li.len()
      || next.column_li[current.column_li.len()..]
        .iter()
        .any(|new| new.dropped || new.state != SchemaState::Public)
      || current
        .column_li
        .iter()
        .zip(&next.column_li)
        .any(|(old, new)| {
          old.col_id != new.col_id || old.dropped != new.dropped || old.state != new.state
        })
    {
      return Err(Error::InvalidTable(
        "type change cannot retire columns or stage online jobs",
      ));
    }
    DdlQueue::<B>::idle_table_fence(
      (
        current.org_id.get(),
        current.db_id.get(),
        current.table_id.get(),
      ),
      lease_raw,
      start_ts,
    )
  }
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Returns the active durable `ADD COLUMN` job for `meta`, if any, via a
  /// single O(1) point lookup (zero scans).
  pub async fn active_add_column_job(
    &self,
    meta: &TableMeta,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let res = self
      .active_add_column_job_in_txn(&txn, meta, deadline)
      .await;
    let _ = txn.rollback().await;
    res
  }

  async fn active_add_column_job_in_txn(
    &self,
    txn: &B::Txn,
    meta: &TableMeta,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<DdlJob>> {
    let ptr_key = add_col_ptr_key(meta.org_id.get(), meta.db_id.get(), meta.table_id.get());
    let Some(bytes) = txn.get(&ptr_key, deadline).await? else {
      return Ok(None);
    };
    let job_bytes: [u8; 8] = bytes
      .try_into()
      .map_err(|_| Error::InvalidJob("corrupt add-column job pointer"))?;
    let job_id = u64::from_be_bytes(job_bytes);
    let shard = self.queue.shard_of(meta.org_id.get());
    let key = active_key(shard, job_id, meta.org_id.get());
    match txn.get(&key, deadline).await? {
      Some(raw) => {
        let job = DdlJob::decode(&raw)?;
        Ok(is_table_add_job(&job, meta).then_some(job))
      }
      None => Ok(None),
    }
  }

  /// Explicitly aborts an unfinished `ADD COLUMN` job, walking any
  /// unpublished column slot backward through the reverse phases to an
  /// `Absent` tombstone (`dropped = true`) and archiving the job as `Failed`.
  pub async fn abort_add_column_job(
    &self,
    meta: &TableMeta,
    job_id: u64,
    call: DdlCall<'_>,
  ) -> Result<TableMeta> {
    let DdlCall { budget, abort } = call;
    let lease = self
      .queue
      .try_table_lease(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let outcome = async {
      let (mut current, _ext_li) = self.read_current_latest(meta, budget).await?;
      validate_same_identity(&current, meta)?;
      let shard = self.queue.shard_of(meta.org_id.get());
      let Some(mut job) = self
        .find_active_add_job(shard, meta, job_id, budget)
        .await?
      else {
        let archived = self
          .find_archived_add_job(shard, meta, job_id, budget)
          .await?;
        return match archived.map(|item| item.state) {
          Some(DdlJobState::Failed) => Ok(current),
          Some(DdlJobState::Done) => Err(Error::InvalidJob("add column job already completed")),
          _ => Err(Error::InvalidJob("add column job not found")),
        };
      };
      let spec = job.add_column_spec()?;
      if let Some(col) = current.column(spec.column.col_id).cloned()
        && !col.dropped
        && col.state != SchemaState::Public
      {
        if col.state == SchemaState::Absent {
          if let Some(found) = current
            .column_li
            .iter_mut()
            .find(|item| item.col_id == col.col_id)
          {
            found.dropped = true;
          }
          if current.identity_col == Some(col.col_id) {
            current.identity_col = None;
          }
          self
            .write_table_cas_fenced(&mut current, &lease, budget, abort)
            .await?;
          self
            .cleanup_dropped_col_autoid(&current, col.col_id, budget)
            .await;
        } else {
          let _ = self
            .retire_column_leased(&mut current, col.col_id, col.state, &lease, call)
            .await?;
        }
      }
      job.state = DdlJobState::Failed;
      self.queue.archive(&job, &lease, budget).await?;
      Ok(current)
    }
    .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Atomically publishes a staged `ALTER TABLE` descriptor (together with its
  /// dialect extensions) in one lease-fenced `table_version`-checked CAS and
  /// archives every staged `AddColumn` job belonging to this statement.
  pub async fn publish_alter_table_batch(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    staged_job_id_li: &[u64],
    call: DdlCall<'_>,
  ) -> Result<TableMeta> {
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    let lease = self
      .queue
      .try_table_lease(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let outcome = async {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let start_ts = match hlc_to_tso_u64(txn.start_ts()) {
        Ok(ts) => ts,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      };
      let prep: Result<_> = async {
        let (current, _stored_ext) = self.read_current_in_txn(&txn, meta, budget).await?;
        validate_same_identity(&current, meta)?;
        if current.table_version != meta.table_version {
          return Err(Error::InvalidTable(
            "concurrent ddl changed the table descriptor",
          ));
        }
        if let Some(active) = self
          .active_add_column_job_in_txn(&txn, &current, deadline)
          .await?
          && !staged_job_id_li.contains(&active.job_id)
        {
          return Err(Error::InvalidJob("table has an unfinished add column job"));
        }
        let shard = self.queue.shard_of(meta.org_id.get());
        let mut jobs = Vec::with_capacity(staged_job_id_li.len());
        for &job_id in staged_job_id_li {
          let Some(job) = self
            .find_active_add_job_in_txn(&txn, shard, meta, job_id, deadline)
            .await?
          else {
            return Err(Error::InvalidJob(
              "staged add column job disappeared before publish",
            ));
          };
          let spec = job.add_column_spec()?;
          let Some(col) = meta.column(spec.column.col_id) else {
            return Err(Error::InvalidJob(
              "staged add column missing from final descriptor",
            ));
          };
          if col.name != spec.column.name
            || col.pg_type != spec.column.pg_type
            || col.elem_type != spec.column.elem_type
            || col.typmod != spec.column.typmod
          {
            return Err(Error::InvalidJob(
              "staged add column definition changed before publish",
            ));
          }
          jobs.push(job);
        }
        let mut next = meta.clone();
        next.table_version = current.table_version.saturating_add(1);
        validate_column_li(&next)?;
        let (fence, mut mutation_li) = self
          .schema_mutation_in_txn(&txn, &next, start_ts, SchemaDiffKind::Alter, budget)
          .await?;
        let obj = obj_key(
          next.org_id.get(),
          next.db_id.get(),
          next.schema_id.get(),
          next.table_id.get(),
        );
        mutation_li.push(
          CatalogMutation::put(
            &obj,
            &next.encode_with_ext(self.catalog_epoch(next.org_id, next.db_id), ext_li)?,
          )
          .with_cond(WriteCond::IfPresent),
        );
        mutation_li.extend(
          lease
            .fence_mutation_li(&txn, start_ts, true, budget)
            .await?,
        );
        Ok((mutation_li, next, jobs, fence))
      }
      .await;
      let (mutation_li, next, jobs, mut fence) = match prep {
        Ok(ok) => ok,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
      fence.epoch = commit_ts;
      self.wait_schema_convergence(fence, budget, abort).await?;
      for mut job in jobs {
        job.state = DdlJobState::Done;
        self.queue.archive(&job, &lease, budget).await?;
      }
      Ok(next)
    }
    .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Drops a column through the reverse online states.
  pub async fn drop_column(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    call: DdlCall<'_>,
  ) -> Result<DropColumnReport> {
    let DdlCall { budget, abort } = call;
    let lease = self
      .queue
      .try_table_lease(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let outcome = self
      .drop_column_leased(meta, col_id, budget, abort, &lease)
      .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Finds one active `ADD COLUMN` job by table and identifier (O(1) point read).
  pub(super) async fn find_active_add_job(
    &self,
    shard: u16,
    meta: &TableMeta,
    job_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let deadline = budget.effective_deadline_checked()?;
    let key = active_key(shard, job_id, meta.org_id.get());
    match self.backend.get(&key, None, deadline).await? {
      Some(bytes) => {
        let job = DdlJob::decode(&bytes)?;
        Ok((job.job_id == job_id && is_table_add_job(&job, meta)).then_some(job))
      }
      None => Ok(None),
    }
  }

  async fn find_active_add_job_in_txn(
    &self,
    txn: &B::Txn,
    shard: u16,
    meta: &TableMeta,
    job_id: u64,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<DdlJob>> {
    let key = active_key(shard, job_id, meta.org_id.get());
    match txn.get(&key, deadline).await? {
      Some(bytes) => {
        let job = DdlJob::decode(&bytes)?;
        Ok((job.job_id == job_id && is_table_add_job(&job, meta)).then_some(job))
      }
      None => Ok(None),
    }
  }

  /// Finds an active `ADD COLUMN` job operating on `col_id` (O(1) point read).
  pub(super) async fn find_active_add_job_for_col(
    &self,
    _shard: u16,
    meta: &TableMeta,
    col_id: ColId,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let Some(job) = self.active_add_column_job(meta, budget).await? else {
      return Ok(None);
    };
    let spec = job.add_column_spec()?;
    if spec.column.col_id == col_id {
      return Ok(Some(job));
    }
    Ok(None)
  }

  /// Finds an archived `ADD COLUMN` job by table and identifier.
  pub(super) async fn find_archived_add_job(
    &self,
    shard: u16,
    meta: &TableMeta,
    job_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let history = self.queue.history(shard, budget).await?;
    Ok(
      history
        .into_iter()
        .find(|job| job.job_id == job_id && is_table_add_job(job, meta)),
    )
  }

  /// Runs the drop-column chain while the table lock is held.
  async fn drop_column_leased(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    budget: TimeoutBudget,
    abort: &AbortToken,
    lease: &TableLease<'_, B>,
  ) -> Result<DropColumnReport> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts());
    let current = self.read_current_in_txn(&txn, meta, budget).await;
    let _ = txn.rollback().await;
    let start_ts = start_ts?;
    let (current, _ext_li) = current?;
    validate_same_identity(&current, meta)?;
    let Some(column) = current.column(col_id).cloned() else {
      return Err(Error::InvalidTable("column is not part of the descriptor"));
    };
    if column.dropped {
      return Ok(DropColumnReport {
        meta: current,
        commit_ts: 0,
        state_li: Vec::new(),
      });
    }
    if column.state == SchemaState::Public && current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    if current
      .index_li
      .iter()
      .any(|index| index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id))
    {
      return Err(Error::InvalidTable(
        "column is still referenced by a secondary index",
      ));
    }
    for index in &current.index_li {
      for raw in [index.expr_raw.as_deref(), index.pred_raw.as_deref()]
        .into_iter()
        .flatten()
      {
        if expr_references_column(&current, raw, col_id)? {
          return Err(Error::InvalidTable(
            "column is still referenced by a secondary index",
          ));
        }
      }
    }
    let mut next = current;
    let mut state_li = Vec::new();
    let mut state = column.state;
    let mut commit_ts = start_ts;
    if state == SchemaState::Absent {
      set_column_state(&mut next, col_id, SchemaState::DeleteOnly)?;
      commit_ts = self
        .write_table_cas_fenced(&mut next, lease, budget, abort)
        .await?;
      state_li.push(SchemaState::DeleteOnly);
      state = SchemaState::DeleteOnly;
    }
    let (final_ts, retire_li) = self
      .retire_column_leased(&mut next, col_id, state, lease, DdlCall { budget, abort })
      .await?;
    state_li.extend(retire_li);
    Ok(DropColumnReport {
      meta: next,
      commit_ts: final_ts.unwrap_or(commit_ts),
      state_li,
    })
  }

  /// Drives a column slot backward (`Public`/`WriteReorg -> WriteOnly ->
  /// DeleteOnly -> Absent`) via leased CAS barriers, marking `dropped = true`
  /// at `Absent` while preserving the `col_id` tombstone slot.
  async fn retire_column_leased(
    &self,
    next: &mut TableMeta,
    col_id: ColId,
    initial_state: SchemaState,
    lease: &TableLease<'_, B>,
    call: DdlCall<'_>,
  ) -> Result<(Option<u64>, Vec<SchemaState>)> {
    let DdlCall { budget, abort } = call;
    let mut state = initial_state;
    let mut commit_ts = None;
    let mut state_li = Vec::new();
    while state != SchemaState::Absent {
      let stage = match state {
        SchemaState::Public | SchemaState::WriteReorg => SchemaState::WriteOnly,
        SchemaState::WriteOnly => SchemaState::DeleteOnly,
        SchemaState::DeleteOnly | SchemaState::Absent => SchemaState::Absent,
      };
      if let Some(found) = next.column_li.iter_mut().find(|item| item.col_id == col_id) {
        found.state = stage;
        if stage == SchemaState::Absent {
          found.dropped = true;
        }
      }
      if stage == SchemaState::Absent && next.identity_col == Some(col_id) {
        next.identity_col = None;
      }
      commit_ts = Some(
        self
          .write_table_cas_fenced(next, lease, budget, abort)
          .await?,
      );
      state_li.push(stage);
      state = stage;
    }
    self.cleanup_dropped_col_autoid(next, col_id, budget).await;
    Ok((commit_ts, state_li))
  }

  /// Invalidates and best-effort deletes the per-column auto-id watermark.
  async fn cleanup_dropped_col_autoid(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    budget: TimeoutBudget,
  ) {
    let key = AutoIdKey::column(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.table_id.get(),
      col_id.get(),
    );
    self.alloc.invalidate(key);
    if let Err(err) = self.alloc.remove(key, budget).await {
      log::warn!(
        "auto-id watermark of dropped column {} stayed: {err}",
        col_id.get()
      );
    }
  }
}

/// Whether `job` is an active `ADD COLUMN` job belonging to `meta`.
pub(super) fn is_table_add_job(job: &DdlJob, meta: &TableMeta) -> bool {
  job.kind == DdlKind::AddColumn
    && job.org_id == meta.org_id.get()
    && job.db_id == meta.db_id.get()
    && job.schema_id == meta.schema_id.get()
    && job.table_id == meta.table_id.get()
}
