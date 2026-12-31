//! Online index lifecycle, unique-key validation and resumable backfill.

use std::time::Duration;

use anydb_base::{
  ColId, Error as BaseError, IndexId, TimeoutBudget, hlc_to_tso_u64, now_instant, tso_physical_ms,
};
use anydb_catalog::{
  CatalogMutation, IndexKind, IndexMeta, SchemaDiffKind, TableMeta, gc_task_open_key, obj_key,
};
use anydb_cdc::Error as CdcError;
use anydb_index::Error as IndexError;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use anydb_spi_rel::IndexState;
use anydb_store::{Error as StoreError, index_range};
use hio_exec::cold_stack;
use hio_sync::AbortToken;

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, DropIndexReport, GinBackfillHost, HnswBuildTarget,
  IndexBuildReq, detached_abort,
  index_build::IndexBuild,
  index_stage::{AbsentStage, IndexBuildStage, StageRun, public_report},
  set_index_state,
};
use crate::{
  error::{Error, Result},
  gc::{GcTask, SafePointPlane},
  job::{DdlJob, DdlJobState, DdlKind, JobCheckpoint, TableLease},
};

/// Statement budget of a best-effort failure cleanup.
const CLEANUP_TIMEOUT_MS: u64 = 5_000;

/// Fresh budget for rolling back a failed build or archiving its job.
///
/// The statement budget that failed the build is usually expired by the time
/// the rollback runs; reusing it would abandon a half-built index.
pub(super) fn cleanup_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(now_instant() + Duration::from_millis(CLEANUP_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Whether two index descriptors describe the same build.
///
/// The lifecycle state is excluded because every stage transition rewrites it,
/// while the identity, columns and physical family must stay fixed.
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
    && left.kind == right.kind
}

/// One claimed index job and the descriptor it targets.
pub(super) struct ResumeIndexCall<'a> {
  pub(super) meta: &'a TableMeta,
  pub(super) job: &'a mut DdlJob,
  pub(super) handle_col: ColId,
  pub(super) batch: u32,
  /// Leave the durable job and descriptor resumable when the caller aborts.
  pub(super) preserve_on_abort: bool,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  pub(super) async fn resume_index_inner<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    spec: ResumeIndexCall<'_>,
    safe_point: &P,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport> {
    let ResumeIndexCall {
      meta,
      job,
      handle_col,
      batch,
      preserve_on_abort,
    } = spec;
    let IndexBuildReq { call, gin } = req;
    let DdlCall { budget, abort } = call;
    if job.kind != DdlKind::CreateIndex {
      return Err(Error::InvalidJob("job is not a CREATE INDEX"));
    }
    let checkpoint = job.checkpoint()?;
    let definition = checkpoint.index.clone();
    let lease = self
      .queue
      .try_table_lease(job.org_id, job.db_id, job.table_id, budget)
      .await?
      .ok_or(Error::LeaseLost)?;
    let shard = lease.shard();
    let outcome = async {
      let (current, _ext_li) = self.read_current_latest(meta, budget).await?;
      let index = match current.index(IndexId::new(checkpoint.object_id)) {
        Some(existing) => {
          if existing.state == IndexState::Absent {
            return Err(Error::InvalidJob("index build was revoked"));
          }
          if let Some(definition) = &definition
            && !same_index_definition(definition, existing)
          {
            return Err(Error::InvalidJob(
              "persisted index definition differs from the descriptor",
            ));
          }
          existing.clone()
        }
        None => {
          let definition =
            definition.ok_or(Error::InvalidTable("index disappeared from the descriptor"))?;
          if definition.kind != IndexKind::BTree {
            return Err(Error::InvalidJob(
              "non-B-tree index cannot use the B-tree recovery path",
            ));
          }
          if current
            .index_li
            .iter()
            .any(|existing| existing.name == definition.name)
          {
            return Err(Error::InvalidJob(
              "same-name index was rebuilt under a different object id",
            ));
          }
          definition
        }
      };
      if job.state != DdlJobState::Running {
        job.state = DdlJobState::Running;
      }
      match self
        .run_index_job(
          IndexBuild {
            meta: &current,
            index: &index,
            handle_col,
            batch,
            hnsw_target: None,
            safe_point: Some(safe_point),
            usage_log: None,
          },
          job,
          &lease,
          call,
          gin,
        )
        .await
      {
        Ok(mut report) => {
          job.state = DdlJobState::Done;
          self.queue.archive(job, &lease, budget).await?;
          report.job_id = job.job_id;
          report.shard = shard;
          Ok(report)
        }
        // A lost lease means another worker now owns the shard and may already
        // be resuming this build; rolling the descriptor back would destroy
        // that worker's index. Leave both the descriptor and the job row to it.
        Err(Error::LeaseLost) => Err(Error::LeaseLost),
        Err(err) => {
          // A recovery worker stopped by shutdown must leave the job exactly as
          // it was so the next instance can resume it.
          if preserve_on_abort && (abort.is_aborted() || is_transient_recovery_error(&err)) {
            return Err(err);
          }
          let cleanup_abort = detached_abort();
          let cleanup = DdlCall {
            budget: cleanup_budget(),
            abort: &cleanup_abort,
          };
          if let Err(rollback) = self
            .rollback_index(&current, index.index_id, &lease, cleanup, None)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(job, &lease, cleanup_budget()).await {
            log::warn!(
              "failed DDL job {} on shard {shard} could not be archived: {archive}",
              job.job_id
            );
          }
          Err(err)
        }
      }
    }
    .await;
    match self.queue.release_table(&lease, cleanup_budget()).await {
      Ok(()) => outcome,
      Err(release) => match outcome {
        Ok(_) => Err(release),
        Err(err) => {
          log::warn!(
            "DDL lease release failed after job {} failed: {release}",
            job.job_id
          );
          Err(err)
        }
      },
    }
  }

  /// Drops one index through the reverse online states.
  pub async fn drop_index(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    call: DdlCall<'_>,
  ) -> Result<DropIndexReport> {
    let DdlCall { budget, abort } = call;
    super::validate_table(meta)?;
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
    let shard = lease.shard();
    let outcome = async {
      let deadline = budget.effective_deadline_checked()?;
      let probe = self.backend().begin(deadline).await?;
      let start_ts = hlc_to_tso_u64(probe.start_ts());
      let _ = probe.rollback().await;
      let start_ts = start_ts?;
      let raw_id = self
        .alloc
        .next_ddl_job_id(meta.org_id, tso_physical_ms(start_ts), budget)
        .await?;
      let job_id = u64::try_from(raw_id).map_err(|_| Error::InvalidTable("DDL job id overflow"))?;
      let mut job = DdlJob::new(
        job_id,
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
        DdlKind::DropIndex,
      );
      job.set_checkpoint(&JobCheckpoint {
        object_id: index_id.get(),
        cursor: Vec::new(),
        applied_n: 0,
        index: None,
      })?;
      job.state = DdlJobState::Running;
      self.queue.submit(&job, &lease, budget).await?;
      let (commit_ts, next, gc_task_id, state_li) = match self
        .run_drop_index(meta, index_id, &lease, budget, abort)
        .await
      {
        Ok(result) => result,
        Err(err) => {
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(&job, &lease, cleanup_budget()).await {
            log::warn!(
              "failed DDL job {} on shard {shard} could not be archived: {archive}",
              job.job_id
            );
          }
          return Err(err);
        }
      };
      job.state = DdlJobState::Done;
      self.queue.archive(&job, &lease, budget).await?;
      Ok(DropIndexReport {
        meta: next,
        commit_ts,
        job_id,
        shard,
        gc_task_id,
        state_li,
      })
    }
    .await;
    match self.queue.release_table(&lease, cleanup_budget()).await {
      Ok(()) => outcome,
      Err(release) => match outcome {
        Ok(_) => Err(release),
        Err(err) => {
          log::warn!(
            "DDL table lease release failed for table {}: {release}",
            lease.table_id()
          );
          Err(err)
        }
      },
    }
  }

  /// Runs the reverse index state machine and schedules the orphaned range.
  async fn run_drop_index(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    lease: &TableLease<'_, B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(u64, TableMeta, Option<u64>, Vec<IndexState>)> {
    let gc_task_id = None;
    let mut state_li = Vec::new();
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let probe = self.backend().begin(deadline).await?;
      let start_ts = hlc_to_tso_u64(probe.start_ts());
      let current = self.read_current_in_txn(&probe, meta, budget).await;
      let _ = probe.rollback().await;
      let start_ts = start_ts?;
      let (mut current, _ext_li) = current?;
      let Some(index) = current.index(index_id).cloned() else {
        return Ok((start_ts, current, gc_task_id, state_li));
      };
      let next_state = match index.state {
        IndexState::Absent => {
          // The descriptor still carries an absent index, so persist its
          // removal instead of leaving disk and the report out of sync.
          current.index_li.retain(|item| item.index_id != index_id);
          let commit_ts = self
            .write_table_cas_fenced(&mut current, lease, budget, abort)
            .await?;
          return Ok((commit_ts, current, gc_task_id, state_li));
        }
        IndexState::Public | IndexState::WriteReorg => IndexState::WriteOnly,
        IndexState::WriteOnly => IndexState::DeleteOnly,
        IndexState::DeleteOnly => IndexState::Absent,
      };
      if next_state != IndexState::Absent {
        set_index_state(&mut current, index_id, next_state)?;
        self
          .write_table_cas_fenced(&mut current, lease, budget, abort)
          .await?;
        state_li.push(next_state);
        continue;
      }
      let (commit_ts, next, task_id) = self
        .finish_index_drop(meta, index_id, lease, DdlCall { budget, abort }, None)
        .await?;
      state_li.push(IndexState::Absent);
      return Ok((commit_ts, next, task_id, state_li));
    }
  }

  /// Runs the phase transitions of one job after its row is durable.
  #[inline(never)]
  pub(super) async fn run_index_job<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    build: IndexBuild<'_, P>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    call: DdlCall<'_>,
    gin: &mut G,
  ) -> Result<CreateIndexReport> {
    let IndexBuild {
      meta,
      index,
      handle_col,
      batch,
      hnsw_target,
      safe_point,
      usage_log,
    } = build;
    let DdlCall { budget, abort } = call;
    let next = meta.clone();
    let index_id = index.index_id;
    let mut run = StageRun {
      job,
      lease,
      budget,
      abort,
      batch,
      hnsw_target,
      safe_point,
      gin,
      handle_col,
      usage_log,
    };
    match next.index(index_id).map(|existing| existing.state) {
      Some(IndexState::Public) => Ok(public_report(next)),
      Some(IndexState::WriteReorg) => {
        let stage = IndexBuildStage::resume(next, index_id);
        cold_stack(self.run_from_write_reorg(stage, &mut run)).await
      }
      Some(IndexState::WriteOnly) => {
        let stage = IndexBuildStage::resume(next, index_id);
        cold_stack(self.run_from_write_only(stage, &mut run)).await
      }
      Some(IndexState::DeleteOnly) => {
        let stage = IndexBuildStage::resume(next, index_id);
        cold_stack(self.run_from_delete_only(stage, &mut run)).await
      }
      Some(IndexState::Absent) | None => {
        let pending = next.index(index_id).is_none().then(|| index.clone());
        let stage = AbsentStage {
          stage: IndexBuildStage::resume(next, index_id),
          pending,
        };
        cold_stack(self.run_from_absent(stage, &mut run)).await
      }
    }
  }

  /// Reverses the online state machine and schedules the orphaned index range.
  ///
  /// The step is strictly monotonic and re-reads the descriptor on every round:
  /// `WriteReorg -> WriteOnly -> DeleteOnly -> Absent`. Only the final
  /// `DeleteOnly -> Absent` transition writes an open GC task, because the
  /// range is still being maintained by DML during the earlier states.
  pub(super) async fn rollback_index(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    lease: &TableLease<'_, B>,
    call: DdlCall<'_>,
    hnsw_target: Option<HnswBuildTarget>,
  ) -> Result<()> {
    let DdlCall { budget, abort } = call;
    loop {
      let Some((mut current, _ext_li)) = self
        .read_table_at(
          (
            meta.org_id.get(),
            meta.db_id.get(),
            meta.schema_id.get(),
            meta.table_id.get(),
          ),
          None,
          budget,
        )
        .await?
      else {
        return Ok(());
      };
      let Some(index) = current.index(index_id).cloned() else {
        return Ok(());
      };
      let next_state = match index.state {
        IndexState::Absent => return Ok(()),
        // A public index is never produced by a failed build; leave it alone
        // instead of destroying a usable index.
        IndexState::Public => return Ok(()),
        IndexState::WriteReorg => IndexState::WriteOnly,
        IndexState::WriteOnly => IndexState::DeleteOnly,
        IndexState::DeleteOnly => IndexState::Absent,
      };
      if next_state != IndexState::Absent {
        set_index_state(&mut current, index_id, next_state)?;
        self
          .write_table_cas_fenced(&mut current, lease, budget, abort)
          .await?;
        continue;
      }
      self
        .finish_index_drop(meta, index_id, lease, call, hnsw_target)
        .await?;
      return Ok(());
    }
  }

  /// Commits the final `DeleteOnly -> Absent` transition under schema-CAS retry.
  ///
  /// The open GC task is written in the same transaction as the descriptor
  /// removal, so the range is never queued while DML still maintains it.
  async fn finish_index_drop(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    lease: &TableLease<'_, B>,
    call: DdlCall<'_>,
    hnsw_target: Option<HnswBuildTarget>,
  ) -> Result<(u64, TableMeta, Option<u64>)> {
    let DdlCall { budget, abort } = call;
    let (commit_ts, current, task_id, ver) = self
      .retry_schema_cas(budget, |txn, start_ts| async move {
        let prep: Result<_> = async {
          let (mut current, ext_li) = self.read_current_in_txn(&txn, meta, budget).await?;
          let Some(index) = current.index(index_id).cloned() else {
            return Err(Error::InvalidTable(
              "index disappeared before its final transition",
            ));
          };
          if index.state != IndexState::DeleteOnly {
            return Err(Error::InvalidTable("index left the delete-only state"));
          }
          let index_key_id =
            i64::try_from(index_id.get()).map_err(|_| Error::InvalidTable("index id overflows"))?;
          // A partitioned HNSW build writes every leaf node into the parent
          // physical graph, so the orphaned range must be taken from that
          // explicit target instead of the leaf descriptor.
          let phys_table_id =
            hnsw_target.map_or(current.phys_table_id, |target| target.phys_table_id);
          let range = index_range(phys_table_id, index_key_id).to_kv_bounds();
          current.index_li.retain(|item| item.index_id != index_id);
          current.table_version = current.table_version.saturating_add(1);
          let task_id = self.next_task_id(start_ts, budget).await?;
          let mut task = GcTask::new(
            task_id,
            current.org_id.get(),
            start_ts,
            phys_table_id,
            vec![range],
          );
          task.stamp_keyspace(self.keyspace(), self.keyspace_slot);
          let (ver, mut mutation_li) = self
            .schema_mutation_in_txn(&txn, &current, start_ts, SchemaDiffKind::Alter, budget)
            .await?;
          let obj = obj_key(
            current.org_id.get(),
            current.db_id.get(),
            current.schema_id.get(),
            current.table_id.get(),
          );
          mutation_li.push(
            CatalogMutation::put(
              &obj,
              &current
                .encode_with_ext(self.catalog_epoch(current.org_id, current.db_id), &ext_li)?,
            )
            .with_cond(WriteCond::IfPresent),
          );
          mutation_li.extend(
            lease
              .fence_mutation_li(&txn, start_ts, true, budget)
              .await?,
          );
          let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
          mutation_li
            .push(CatalogMutation::put(&gc_key, &task.encode()?).with_cond(WriteCond::IfAbsent));
          Ok((mutation_li, current, task_id, task, ver))
        }
        .await;
        let (mutation_li, current, task_id, task, mut ver) = match prep {
          Ok(ok) => ok,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
        let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
        ver.epoch = commit_ts;
        if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
          log::warn!(
            "GC task {} stayed open after its DDL committed: {err}",
            task.task_id
          );
        }
        Ok((commit_ts, current, task_id, ver))
      })
      .await?;
    self.wait_schema_convergence(ver, budget, abort).await?;
    Ok((commit_ts, current, Some(task_id)))
  }
}

/// Whether a recovery failure is transient enough to keep the job resumable.
///
/// Timeouts, network failures and retryable storage conflicts say nothing
/// about the index definition, so rolling the half-built index back would
/// destroy a build that a later scan can finish.
fn is_transient_recovery_error(error: &Error) -> bool {
  match error {
    Error::Timeout(_) => true,
    Error::Kv(err) => is_transient_kv(err),
    Error::Store(err) => match err.as_ref() {
      StoreError::Kv(kv) => is_transient_kv(kv),
      StoreError::Timeout(_) => true,
      StoreError::Base(err) => is_transient_base(err),
      StoreError::Index(IndexError::Kv(kv)) => is_transient_kv(kv),
      other => other.timeout_kind().is_some() || other.is_retryable(),
    },
    Error::Index(err) => match err.as_ref() {
      IndexError::Kv(kv) => is_transient_kv(kv),
      _ => false,
    },
    Error::Cdc(err) => match err.as_ref() {
      CdcError::Kv(kv) => is_transient_kv(kv),
      CdcError::Base(err) => is_transient_base(err),
      _ => false,
    },
    Error::Base(err) => is_transient_base(err),
    _ => false,
  }
}

/// Whether one store error reports a retryable timeout, conflict or transport.
fn is_transient_base(error: &BaseError) -> bool {
  matches!(
    error,
    BaseError::Timeout(_)
      | BaseError::Io(_)
      | BaseError::Conflict
      | BaseError::Deadlock
      | BaseError::Canceled
  )
}

/// Whether one KV error reports a retryable timeout, conflict or transport.
fn is_transient_kv(error: &KvErr) -> bool {
  error.is_retryable() || matches!(error, KvErr::Unavailable(_) | KvErr::LockTimeout)
}
