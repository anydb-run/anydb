//! Online `ADD COLUMN` lifecycle and its durable, job-backed phase transitions.
//!
//! `ADD COLUMN` creates a durable `SYS_DDL_JOB` row carrying a non-reusable job
//! identifier, the base table generation, the full bound column definition, the
//! execution mode, and the backfill progress cursor. Resuming reads only that
//! job's persisted specification; guessing a retry by column slot and name or
//! skipping backfill through a caller-supplied boolean is forbidden.

use anydb_base::{ColId, hlc_to_tso_u64};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta};
use anydb_index::compile_expr;
use anydb_spi_kv::{KvStore, KvTxn};

use super::{
  AddColumnJobReq, AddColumnReport, BackfillJob, DdlCall, DdlExecutor, index::cleanup_budget,
  validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result},
  job::{AddColumnJobSpec, AddColumnMode, DdlJob, DdlJobState, DdlKind, TableLease},
};

/// Forward phases of one added column after its initial `DeleteOnly` slot.
const ADD_COLUMN_STAGE_LI: [SchemaState; 2] = [SchemaState::WriteOnly, SchemaState::WriteReorg];

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Adds one column through a fresh durable job (rejects any unfinished
  /// add-column job or non-public column on the table instead of guessing).
  pub async fn add_column(
    &self,
    meta: &TableMeta,
    column: ColumnMeta,
    volatile: bool,
    handle_col: ColId,
    call: DdlCall<'_>,
  ) -> Result<AddColumnReport> {
    let mode = if volatile {
      AddColumnMode::VolatileBackfill
    } else {
      AddColumnMode::MetadataOnly
    };
    self
      .add_column_job(
        meta,
        AddColumnJobReq {
          task_id: None,
          column,
          mode,
          handle_col,
        },
        call,
      )
      .await
  }

  /// Adds or resumes one column strictly through durable job identity.
  ///
  /// When `req.task_id` is `None`, any active `AddColumn` job or non-public
  /// column on the table fails with [`Error::InvalidJob`]. When `req.task_id`
  /// is `Some(id)`, the call resumes strictly from the persisted
  /// [`AddColumnJobSpec`] (rejecting any heterogeneous caller definition) or
  /// returns idempotently if that job is already archived as `Done`.
  pub async fn add_column_job(
    &self,
    meta: &TableMeta,
    req: AddColumnJobReq,
    call: DdlCall<'_>,
  ) -> Result<AddColumnReport> {
    let DdlCall { budget, abort } = call;
    validate_table(meta)?;
    if req.column.col_id.get() < 1 {
      return Err(Error::InvalidTable("column ids must be at least one"));
    }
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
      .add_column_leased(meta, req, DdlCall { budget, abort }, &lease)
      .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Resumes an existing `ADD COLUMN` job reading only its persisted job row.
  pub async fn resume_add_column_job(
    &self,
    meta: &TableMeta,
    job_id: u64,
    call: DdlCall<'_>,
  ) -> Result<AddColumnReport> {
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
    let outcome = self
      .resume_add_column_leased(meta, job_id, DdlCall { budget, abort }, &lease)
      .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Publishes an `ADD COLUMN` after its backfill or barrier scan completed
  /// and archives the matching durable job row.
  pub async fn finish_add_column(
    &self,
    meta: &TableMeta,
    col_id: ColId,
    call: DdlCall<'_>,
  ) -> Result<TableMeta> {
    self.finish_add_column_inner(meta, None, col_id, call).await
  }

  /// Publishes a job-backed `ADD COLUMN` verifying its durable `job_id`.
  pub async fn finish_add_column_job(
    &self,
    meta: &TableMeta,
    job_id: u64,
    col_id: ColId,
    call: DdlCall<'_>,
  ) -> Result<TableMeta> {
    self
      .finish_add_column_inner(meta, Some(job_id), col_id, call)
      .await
  }

  /// Publishes one completed `ADD COLUMN` and archives its job row.
  async fn finish_add_column_inner(
    &self,
    meta: &TableMeta,
    expected_job_id: Option<u64>,
    col_id: ColId,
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
      let (mut next, _ext_li) = self.read_current_latest(meta, budget).await?;
      validate_same_identity(&next, meta)?;
      let shard = self.queue.shard_of(meta.org_id.get());
      let job_opt = match expected_job_id {
        Some(job_id) => {
          let Some(job) = self
            .find_active_add_job(shard, meta, job_id, budget)
            .await?
          else {
            let archived = self
              .find_archived_add_job(shard, meta, job_id, budget)
              .await?;
            return match archived.map(|item| item.state) {
              Some(DdlJobState::Done) => Ok(next),
              Some(DdlJobState::Failed) => {
                Err(Error::InvalidJob("add column job was already aborted"))
              }
              _ => Err(Error::InvalidJob("add column job not found")),
            };
          };
          let spec = job.add_column_spec()?;
          if spec.column.col_id != col_id {
            return Err(Error::InvalidJob(
              "add column job targets a different column",
            ));
          }
          Some(job)
        }
        None => {
          self
            .find_active_add_job_for_col(shard, meta, col_id, budget)
            .await?
        }
      };
      set_column_state(&mut next, col_id, SchemaState::Public)?;
      self
        .write_table_cas_fenced(&mut next, &lease, budget, abort)
        .await?;
      if let Some(mut job) = job_opt {
        job.state = DdlJobState::Done;
        self.queue.archive(&job, &lease, budget).await?;
      }
      Ok(next)
    }
    .await;
    self.finish_column_call(outcome, &lease).await
  }

  /// Runs a fresh or explicit-task-id add-column chain while holding the table lease.
  async fn add_column_leased(
    &self,
    meta: &TableMeta,
    req: AddColumnJobReq,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
  ) -> Result<AddColumnReport> {
    if let Some(req_id) = req.task_id {
      let shard = self.queue.shard_of(meta.org_id.get());
      if let Some(job) = self
        .find_active_add_job(shard, meta, req_id, call.budget)
        .await?
      {
        let spec = job.add_column_spec()?;
        if !spec.matches_definition(&req.column, req.mode) {
          return Err(Error::InvalidJob(
            "add column job definition conflicts with active task",
          ));
        }
        return self.advance_add_column_job(meta, job, call, lease).await;
      }
      let archived = self
        .find_archived_add_job(shard, meta, req_id, call.budget)
        .await?;
      return match archived.map(|item| item.state) {
        Some(DdlJobState::Done) => {
          let deadline = call.budget.effective_deadline_checked()?;
          let txn = self.backend.begin(deadline).await?;
          let start_ts = hlc_to_tso_u64(txn.start_ts());
          let current = self.read_current_in_txn(&txn, meta, call.budget).await;
          let _ = txn.rollback().await;
          let start_ts = start_ts?;
          let (current, _ext_li) = current?;
          Ok(AddColumnReport {
            meta: current,
            commit_ts: start_ts,
            job_id: Some(req_id),
            backfill: None,
            state_li: Vec::new(),
          })
        }
        Some(DdlJobState::Failed) => Err(Error::InvalidJob("add column job was already aborted")),
        _ => Err(Error::InvalidJob("add column job not found")),
      };
    }

    let DdlCall { budget, .. } = call;
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts());
    let current = self.read_current_in_txn(&txn, meta, budget).await;
    let _ = txn.rollback().await;
    let start_ts = start_ts?;
    let (current, _ext_li) = current?;
    validate_same_identity(&current, meta)?;
    if self
      .active_add_column_job(&current, budget)
      .await?
      .is_some()
    {
      return Err(Error::InvalidJob("table has an unfinished add column job"));
    }
    if current
      .column_li
      .iter()
      .any(|col| !col.dropped && col.state != SchemaState::Public)
    {
      return Err(Error::InvalidJob(
        "table has an unpublished column without an active matching task",
      ));
    }
    if current.table_version != meta.table_version {
      return Err(Error::InvalidTable(
        "concurrent ddl changed the table descriptor",
      ));
    }
    if current
      .column_li
      .iter()
      .any(|item| !item.dropped && item.name == req.column.name)
    {
      return Err(Error::InvalidTable("column name already exists"));
    }
    if current
      .column_li
      .iter()
      .any(|item| item.col_id == req.column.col_id)
    {
      return Err(Error::InvalidTable("column id already exists"));
    }

    let mut column = req.column;
    if req.mode.needs_backfill() {
      column.missing_val = None;
    }
    column.state = SchemaState::DeleteOnly;
    let job_id = self.next_task_id(start_ts, budget).await?;
    let spec = AddColumnJobSpec {
      job_id,
      table_version: current.table_version,
      column,
      mode: req.mode,
      handle_col: req.handle_col,
      cursor: Vec::new(),
      applied_n: 0,
    };
    let mut job = DdlJob::new(
      job_id,
      current.org_id.get(),
      current.db_id.get(),
      current.schema_id.get(),
      current.table_id.get(),
      DdlKind::AddColumn,
    );
    job.state = DdlJobState::Running;
    job.set_add_column_spec(&spec)?;
    self.queue.submit(&job, lease, budget).await?;
    self.advance_add_column_job(meta, job, call, lease).await
  }

  /// Resumes an active `ADD COLUMN` job reading only its own persisted spec.
  async fn resume_add_column_leased(
    &self,
    meta: &TableMeta,
    job_id: u64,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
  ) -> Result<AddColumnReport> {
    let shard = self.queue.shard_of(meta.org_id.get());
    if let Some(job) = self
      .find_active_add_job(shard, meta, job_id, call.budget)
      .await?
    {
      return self.advance_add_column_job(meta, job, call, lease).await;
    }
    let archived = self
      .find_archived_add_job(shard, meta, job_id, call.budget)
      .await?;
    match archived.map(|item| item.state) {
      Some(DdlJobState::Done) => {
        let deadline = call.budget.effective_deadline_checked()?;
        let txn = self.backend.begin(deadline).await?;
        let start_ts = hlc_to_tso_u64(txn.start_ts());
        let current = self.read_current_in_txn(&txn, meta, call.budget).await;
        let _ = txn.rollback().await;
        let start_ts = start_ts?;
        let (current, _ext_li) = current?;
        Ok(AddColumnReport {
          meta: current,
          commit_ts: start_ts,
          job_id: Some(job_id),
          backfill: None,
          state_li: Vec::new(),
        })
      }
      Some(DdlJobState::Failed) => Err(Error::InvalidJob("add column job was already aborted")),
      _ => Err(Error::InvalidJob("add column job not found")),
    }
  }

  /// Advances one durable `ADD COLUMN` job from its persisted state using only
  /// the parameters recorded inside `job`.
  async fn advance_add_column_job(
    &self,
    meta: &TableMeta,
    mut job: DdlJob,
    call: DdlCall<'_>,
    lease: &TableLease<'_, B>,
  ) -> Result<AddColumnReport> {
    let DdlCall { budget, abort } = call;
    let spec = job.add_column_spec()?;
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let start_ts = hlc_to_tso_u64(txn.start_ts());
    let current = self.read_current_in_txn(&txn, meta, budget).await;
    let _ = txn.rollback().await;
    let start_ts = start_ts?;
    let (mut next, _ext_li) = current?;
    validate_same_identity(&next, meta)?;
    let mut state_li = Vec::new();
    let mut commit_ts = start_ts;
    let mut state = match next.column(spec.column.col_id).cloned() {
      Some(found) => {
        if found.dropped || found.state == SchemaState::Absent {
          return Err(Error::InvalidTable("column slot was dropped"));
        }
        if found.name != spec.column.name
          || found.pg_type != spec.column.pg_type
          || found.elem_type != spec.column.elem_type
          || found.typmod != spec.column.typmod
          || found.not_null != spec.column.not_null
          || found.attgenerated != spec.column.attgenerated
        {
          return Err(Error::InvalidJob(
            "persisted column does not match add column job definition",
          ));
        }
        found.state
      }
      None => {
        let mut col = spec.column.clone();
        col.state = SchemaState::DeleteOnly;
        next.column_li.push(col);
        next.column_li.sort_by_key(|item| item.col_id.get());
        validate_column_li(&next)?;
        commit_ts = self
          .write_table_cas_fenced(&mut next, lease, budget, abort)
          .await?;
        state_li.push(SchemaState::DeleteOnly);
        SchemaState::DeleteOnly
      }
    };
    if state == SchemaState::Public {
      job.state = DdlJobState::Done;
      self.queue.archive(&job, lease, budget).await?;
      return Ok(AddColumnReport {
        meta: next,
        commit_ts,
        job_id: Some(spec.job_id),
        backfill: None,
        state_li,
      });
    }
    for stage in ADD_COLUMN_STAGE_LI {
      if column_state_rank(stage) <= column_state_rank(state) {
        continue;
      }
      set_column_state(&mut next, spec.column.col_id, stage)?;
      commit_ts = self
        .write_table_cas_fenced(&mut next, lease, budget, abort)
        .await?;
      state_li.push(stage);
      state = stage;
    }
    if !spec.mode.needs_barrier() && state != SchemaState::Public {
      set_column_state(&mut next, spec.column.col_id, SchemaState::Public)?;
      commit_ts = self
        .write_table_cas_fenced(&mut next, lease, budget, abort)
        .await?;
      state_li.push(SchemaState::Public);
      state = SchemaState::Public;
      job.state = DdlJobState::Done;
      self.queue.archive(&job, lease, budget).await?;
    }
    let backfill =
      (spec.mode.needs_barrier() && state == SchemaState::WriteReorg).then(|| BackfillJob {
        job_id: Some(spec.job_id),
        mode: spec.mode,
        table: next.clone(),
        column: spec.column.clone(),
        handle_col: spec.handle_col,
        cursor: spec.cursor,
        applied_n: spec.applied_n,
      });
    Ok(AddColumnReport {
      meta: next,
      commit_ts,
      job_id: Some(spec.job_id),
      backfill,
      state_li,
    })
  }

  /// Releases the table lock and keeps the operation's own failure first.
  pub(super) async fn finish_column_call<T>(
    &self,
    outcome: Result<T>,
    lease: &TableLease<'_, B>,
  ) -> Result<T> {
    match self.queue.release_table(lease, cleanup_budget()).await {
      Ok(()) => outcome,
      Err(release) => match outcome {
        Ok(_) => Err(release),
        Err(err) => {
          log::warn!("DDL table lease release failed after a column change: {release}");
          Err(err)
        }
      },
    }
  }
}

/// Numeric order of one forward column phase.
fn column_state_rank(state: SchemaState) -> u8 {
  match state {
    SchemaState::Absent => 0,
    SchemaState::DeleteOnly => 1,
    SchemaState::WriteOnly => 2,
    SchemaState::WriteReorg => 3,
    SchemaState::Public => 4,
  }
}

/// Moves one column to the next online phase.
pub(super) fn set_column_state(
  meta: &mut TableMeta,
  col_id: ColId,
  state: SchemaState,
) -> Result<()> {
  let column = meta
    .column_li
    .iter_mut()
    .find(|column| column.col_id == col_id)
    .ok_or(Error::InvalidTable("column is not part of the descriptor"))?;
  column.state = state;
  Ok(())
}

/// Whether a compiled index expression or predicate references one column.
pub(super) fn expr_references_column(meta: &TableMeta, raw: &[u8], col_id: ColId) -> Result<bool> {
  let live_col_id_li: Vec<ColId> = meta
    .column_li
    .iter()
    .filter(|column| !column.dropped)
    .map(|column| column.col_id)
    .collect();
  let plan = compile_expr(raw, live_col_id_li)
    .map_err(|_| Error::InvalidTable("cannot verify a column reference in an index expression"))?;
  Ok(plan.referenced_col_li().contains(&col_id))
}
