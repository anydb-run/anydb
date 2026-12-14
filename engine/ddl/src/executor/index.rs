//! Online index lifecycle, unique-key validation and resumable backfill.

use std::time::{Duration, Instant};

use anydb_base::{ColId, IndexId, ScopeId, TimeoutBudget, TimeoutKind, tso_physical_ms};
use anydb_catalog::{IndexKind, IndexState, SchemaDiffKind, TableMeta, gc_task_key, obj_key};
use anydb_index::{Handle, Maintainer, Row};
use anydb_kv::{GcPd, GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::index_scope_range;
use hio::maybe_yield;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use super::{
  BACKFILL_BUSY_THRESHOLD_MS, CheckpointCadence, CreateIndexReport, DdlCall, DdlExecutor,
  DropIndexReport, GinBackfillHost, HnswBuildTarget, IndexBuildReq, decode_projected,
  detached_abort,
  index_build::{BackfillCtx, BackfillRun, IndexBuild, RowPair},
  index_stage::{AbsentStage, IndexBuildStage, StageRun, public_report},
  is_retryable_write, set_index_state,
};
use crate::{
  error::{Error, Result},
  gc::GcTask,
  job::{DdlJob, DdlJobState, DdlKind, JobCheckpoint, TableLease, commit_mutation_li_at},
};

/// Statement budget of a best-effort failure cleanup.
const CLEANUP_TIMEOUT_MS: u64 = 5_000;

/// Fresh budget for rolling back a failed build or archiving its job.
///
/// The statement budget that failed the build is usually expired by the time
/// the rollback runs; reusing it would abandon a half-built index.
pub(super) fn cleanup_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(CLEANUP_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Whether two index descriptors describe the same build.
///
/// The lifecycle state is excluded because every stage transition rewrites it,
/// while the identity, columns and physical family must stay fixed.
fn same_index_definition(
  left: &anydb_catalog::IndexMeta,
  right: &anydb_catalog::IndexMeta,
) -> bool {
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

impl<B: KvClient> DdlExecutor<B> {
  pub(super) async fn resume_index_inner<G: GinBackfillHost, P: GcPd>(
    &self,
    spec: ResumeIndexCall<'_>,
    pd: Option<&P>,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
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
      .try_table_lease(job.tenant_id, job.db_id, job.table_id, budget)
      .await?
      .ok_or(Error::LeaseLost)?;
    let shard = lease.shard();
    let outcome = async {
      let start_ts = self.backend().tso().await?;
      let (current, _ext_li) = self.read_current(meta, start_ts, budget).await?;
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
            pd,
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
          for _ in 0..64 {
            hio::yield_now().await;
          }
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
          if preserve_on_abort && abort.is_aborted() {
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
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.table_id.get(),
        budget,
      )
      .await?
      .ok_or(Error::LeaseLost)?;
    let shard = lease.shard();
    let outcome = async {
      let start_ts = self.backend().tso().await?;
      let raw_id = self
        .alloc
        .next_ddl_job_id(meta.tenant_id, tso_physical_ms(start_ts), budget)
        .await?;
      let job_id = u64::try_from(raw_id).map_err(|_| Error::InvalidTable("DDL job id overflow"))?;
      let mut job = DdlJob::new(
        job_id,
        meta.tenant_id.get(),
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
      let start_ts = self.backend().tso().await?;
      let (mut current, _ext_li) = self.read_current(meta, start_ts, budget).await?;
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
  pub(super) async fn run_index_job<G: GinBackfillHost, P: GcPd>(
    &self,
    build: IndexBuild<'_, P>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    call: DdlCall<'_>,
    gin: &mut G,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let IndexBuild {
      meta,
      index,
      handle_col,
      batch,
      hnsw_target,
      pd,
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
      pd,
      gin,
      handle_col,
    };
    match next.index(index_id).map(|existing| existing.state) {
      Some(IndexState::Public) => Ok(public_report(next)),
      Some(IndexState::WriteReorg) => {
        let stage = IndexBuildStage::resume(next, index_id);
        self.run_from_write_reorg(stage, &mut run).await
      }
      Some(IndexState::WriteOnly) => {
        let stage = IndexBuildStage::resume(next, index_id);
        self.run_from_write_only(stage, &mut run).await
      }
      Some(IndexState::DeleteOnly) => {
        let stage = IndexBuildStage::resume(next, index_id);
        self.run_from_delete_only(stage, &mut run).await
      }
      Some(IndexState::Absent) | None => {
        let pending = next.index(index_id).is_none().then(|| index.clone());
        let stage = AbsentStage {
          stage: IndexBuildStage::resume(next, index_id),
          pending,
        };
        self.run_from_absent(stage, &mut run).await
      }
    }
  }

  /// Backfills every row of one table into one index in bounded transactions.
  pub(super) async fn backfill_index<P: GcPd>(
    &self,
    ctx: BackfillCtx<'_>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    run: BackfillRun<'_, P>,
  ) -> Result<usize> {
    let BackfillRun {
      batch,
      budget,
      abort,
      pd: _,
    } = run;
    let BackfillCtx {
      store,
      index,
      spec,
      prefix,
      projection,
    } = ctx;
    let start_cursor = job.checkpoint()?.cursor;
    let mut applied_n = job.checkpoint()?.applied_n;
    let index_def = job.checkpoint()?.index;
    let span = store.row_range().to_kv_bounds();
    let mut scanned = 0_usize;
    let mut cadence = CheckpointCadence::new();
    let mut dirty = false;
    for (task_begin, task_end) in self.backfill_task_li(&span) {
      let mut cursor = if start_cursor.is_empty() {
        task_begin
      } else {
        start_cursor.clone().max(task_begin)
      };
      if !task_end.is_empty() && cursor >= task_end {
        continue;
      }
      let mut effective = batch;
      let mut unit_retry = 0_u8;
      loop {
        if abort.is_aborted() {
          return Err(Error::Timeout(TimeoutKind::Statement));
        }
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        let ts = self.backend().tso().await?;
        let used = effective;
        let pair_li = self
          .backend()
          .scan(ScanReq {
            begin: cursor.clone(),
            end: task_end.clone(),
            limit: used,
            ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: BACKFILL_BUSY_THRESHOLD_MS,
            not_fill_cache: true,
            request_source: crate::INTERNAL_DDL_SOURCE,
            budget,
            now: Instant::now(),
          })
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let mutation_li = self
          .build_index_mutation_li(
            BackfillCtx {
              store,
              index,
              spec,
              prefix,
              projection,
            },
            ts,
            &pair_li,
            budget,
          )
          .await?;
        // The data batch carries no scheduler lock: the table lock is renewed
        // by the periodic checkpoint below, so a wide batch is one plain
        // transaction instead of a cross-region 2PC hotspot.
        match commit_mutation_li_at(self.backend(), mutation_li, ts, budget).await {
          Ok(_) => {
            scanned = scanned.saturating_add(pair_li.len());
            applied_n = applied_n.saturating_add(pair_li.len() as u64);
            effective = used.saturating_mul(2).min(batch);
            unit_retry = 0;
          }
          Err(err) if is_retryable_write(&err) => {
            // A committed takeover conflicts on the lease row. Distinguish it
            // from a concurrent row write by re-reading the durable lease
            // before shrinking the batch and retrying.
            lease.validate(budget).await?;
            if effective > 1 {
              effective = (effective / 2).max(1);
            } else if unit_retry < 4 {
              unit_retry = unit_retry.saturating_add(1);
            } else {
              return Err(err);
            }
            maybe_yield().await;
            continue;
          }
          Err(err) => return Err(err),
        }
        let Some((last, _)) = pair_li.last() else {
          break;
        };
        let next_cursor = anydb_base::next_key(last);
        job.set_checkpoint(&JobCheckpoint {
          object_id: index.index_id.get(),
          cursor: next_cursor.clone(),
          applied_n,
          index: index_def.clone(),
        })?;
        dirty = true;
        if cadence.due() {
          self.queue.checkpoint(job, lease, budget).await?;
          dirty = false;
        }
        cursor = next_cursor;
        // A short page is the last one, but its cursor must still reach the
        // durable checkpoint: otherwise a restart repeats the tail page.
        if pair_li.len() < used as usize {
          break;
        }
        if !task_end.is_empty() && cursor >= task_end {
          break;
        }
        maybe_yield().await;
      }
    }
    if dirty {
      // Expose the committed backfill with its checkpoint still in memory.
      for _ in 0..64 {
        hio::yield_now().await;
      }
      self.queue.checkpoint(job, lease, budget).await?;
    }
    Ok(scanned)
  }

  /// Builds one backfill batch, validating unique keys against the snapshot
  /// and against every key written by an earlier batch.
  async fn build_index_mutation_li(
    &self,
    ctx: BackfillCtx<'_>,
    ts: u64,
    pair_li: &[RowPair],
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    let BackfillCtx {
      store,
      index,
      spec,
      prefix,
      projection,
    } = ctx;
    let mut mutation_li = Vec::with_capacity(pair_li.len());
    let mut seen = HashMap::with_capacity(pair_li.len());
    let mut unique_key_li = Vec::new();
    let mut unique_put_li = Vec::new();
    for (key, raw) in pair_li {
      let pk_tuple = key.strip_prefix(prefix).ok_or(Error::InvalidTable(
        "scanned row key escaped the table prefix",
      ))?;
      let value_li = decode_projected(store, raw, projection)?;
      let handle = Handle::from_pk_suffix(pk_tuple, store.meta().handle_kind())?;
      let row = Row::from_field_li(value_li);
      let Some(write) = Maintainer::with_state(spec, index.state).backfill(&row, &handle)? else {
        continue;
      };
      match write.value {
        Some(value) if index.unique => {
          if let Some(previous) = seen.get(&write.key) {
            if previous != &value {
              return Err(Error::UniqueViolation(index.index_id.get()));
            }
            continue;
          }
          seen.insert(write.key.clone(), value.clone());
          unique_key_li.push(write.key.clone());
          unique_put_li.push((write.key, value));
        }
        Some(value) => mutation_li.push(MutationEntry::put(&write.key, &value)),
        None => mutation_li.push(MutationEntry::delete(&write.key)),
      }
    }
    if unique_key_li.is_empty() {
      return Ok(mutation_li);
    }
    let existing_li = self
      .backend()
      .get(GetReq {
        key_li: unique_key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    for ((key, value), existing) in unique_put_li.into_iter().zip(existing_li) {
      match existing {
        Some(previous) if previous == value => {}
        Some(_) => return Err(Error::UniqueViolation(index.index_id.get())),
        None => {
          mutation_li.push(MutationEntry::put(&key, &value).with_assertion(Assertion::NotExist))
        }
      }
    }
    Ok(mutation_li)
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
      let start_ts = self.backend().tso().await?;
      let Some((mut current, _ext_li)) = self
        .read_table(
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
      .retry_schema_cas(budget, |start_ts| async move {
        let (mut current, ext_li) = self.read_current(meta, start_ts, budget).await?;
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
        let (phys_table_id, scope_id) = hnsw_target
          .map_or((current.phys_table_id, current.scope_id), |target| {
            (target.phys_table_id, target.scope_id)
          });
        let range = index_scope_range(phys_table_id, index_key_id, scope_id).to_kv_bounds();
        current.index_li.retain(|item| item.index_id != index_id);
        current.table_version = current.table_version.saturating_add(1);
        let task_id = self.next_task_id(start_ts, budget).await?;
        let mut task = GcTask::new(
          task_id,
          current.tenant_id.get(),
          start_ts,
          phys_table_id,
          scope_id.map(ScopeId::get),
          vec![range],
        );
        task.stamp_keyspace(self.backend().keyspace());
        let (ver, mut mutation_li) = self
          .schema_mutation_li(&current, start_ts, SchemaDiffKind::Alter, budget)
          .await?;
        let obj = obj_key(
          current.tenant_id.get(),
          current.db_id.get(),
          current.schema_id.get(),
          current.table_id.get(),
        );
        mutation_li.push(
          MutationEntry::put(
            &obj,
            &current.encode_with_ext(
              self.catalog_epoch(current.tenant_id, current.db_id),
              &ext_li,
            )?,
          )
          .with_assertion(Assertion::Exist),
        );
        mutation_li.extend(lease.fence_mutation_li(start_ts, true, budget).await?);
        let gc_key = gc_task_key(task.tenant_id, task.task_id);
        mutation_li
          .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
        let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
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
