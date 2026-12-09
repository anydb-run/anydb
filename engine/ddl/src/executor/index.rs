//! Online index lifecycle, unique-key validation and resumable backfill.

use std::time::Instant;

use anydb_base::{ColId, IndexId, ScopeId, TimeoutBudget, TimeoutKind, tso_physical_ms};
use anydb_catalog::{
  IndexKind, IndexMeta, IndexState, SchemaDiffKind, TableMeta, gc_task_key, obj_key,
};
use anydb_index::{Handle, Maintainer, Row};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{TableStore, index_scope_range};
use hio::maybe_yield;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, DropIndexReport, GinBackfillHost, IndexBuildReq,
  NoGinHost, decode_projected,
  family::FamilyBuild,
  index_build::{
    BackfillCtx, BackfillRun, IndexBuild, RowPair, backfill_projection, validate_build,
  },
  is_retryable_write, read_required, read_table_at, set_index_state, successor,
};
use crate::{
  error::{Error, Result},
  gc::{GcTask, range_pair},
  job::{DdlJob, DdlJobState, DdlKind, JobCheckpoint, ShardLease, commit_mutation_li_at},
};

impl<B: KvClient> DdlExecutor<B> {
  /// Builds one secondary index online through the forward-only phases.
  pub async fn create_index(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    call: DdlCall<'_>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .create_index_with_gin(
        meta,
        index,
        handle_col,
        batch,
        IndexBuildReq {
          call,
          gin: &mut NoGinHost,
        },
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder.
  pub async fn create_index_with_gin<G: GinBackfillHost>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let IndexBuildReq { call, gin } = req;
    let DdlCall { budget, abort } = call;
    super::validate_table(meta)?;
    super::validate_column_li(meta)?;
    validate_build(meta, &index, handle_col, batch)?;
    if matches!(index.kind, IndexKind::Gin { .. }) {
      gin.validate()?;
    }
    let shard = self.queue.shard_of(meta.tenant_id.get());
    let lease = self
      .queue
      .try_lease(shard, budget)
      .await
      .ok_or(Error::LeaseLost)?;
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
        DdlKind::CreateIndex,
      );
      job.set_checkpoint(&JobCheckpoint {
        object_id: index.index_id.get(),
        cursor: Vec::new(),
        applied_n: 0,
      })?;
      job.state = DdlJobState::Running;
      self.queue.submit(&job, &lease, budget).await?;
      match self
        .run_index_job(
          IndexBuild {
            meta,
            index: &index,
            handle_col,
            batch,
          },
          &mut job,
          &lease,
          call,
          gin,
        )
        .await
      {
        Ok(mut report) => {
          job.state = DdlJobState::Done;
          self.queue.archive(&job, &lease, budget).await?;
          report.job_id = job.job_id;
          report.shard = shard;
          Ok(report)
        }
        Err(err) => {
          if let Err(rollback) = self
            .rollback_index(meta, index.index_id, budget, abort)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(&job, &lease, budget).await {
            log::warn!("failed DDL job could not be archived: {archive}");
          }
          Err(err)
        }
      }
    }
    .await;
    let _ = self.queue.release(&lease, budget).await;
    outcome
  }

  /// Resumes one claimed `CREATE INDEX` job from its durable cursor.
  pub async fn resume_index(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    call: DdlCall<'_>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    self
      .resume_index_with_gin(
        meta,
        job,
        handle_col,
        batch,
        IndexBuildReq {
          call,
          gin: &mut NoGinHost,
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder.
  pub async fn resume_index_with_gin<G: GinBackfillHost>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: IndexBuildReq<'_, G>,
  ) -> Result<CreateIndexReport>
  where
    B: Clone,
  {
    let IndexBuildReq { call, gin } = req;
    let DdlCall { budget, abort } = call;
    if job.kind != DdlKind::CreateIndex {
      return Err(Error::InvalidJob("job is not a CREATE INDEX"));
    }
    let checkpoint = job.checkpoint()?;
    let shard = self.queue.shard_of(job.tenant_id);
    let lease = self
      .queue
      .try_lease(shard, budget)
      .await
      .ok_or(Error::LeaseLost)?;
    let outcome = async {
      let start_ts = self.backend().tso().await?;
      let (current, _ext_li) = read_required(self.backend(), meta, start_ts, budget).await?;
      let index = current
        .index(IndexId::new(checkpoint.object_id))
        .cloned()
        .ok_or(Error::InvalidTable("index disappeared from the descriptor"))?;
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
        Err(err) => {
          if let Err(rollback) = self
            .rollback_index(&current, index.index_id, budget, abort)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(job, &lease, budget).await {
            log::warn!("failed DDL job could not be archived: {archive}");
          }
          Err(err)
        }
      }
    }
    .await;
    let _ = self.queue.release(&lease, budget).await;
    outcome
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
    let shard = self.queue.shard_of(meta.tenant_id.get());
    let lease = self
      .queue
      .try_lease(shard, budget)
      .await
      .ok_or(Error::LeaseLost)?;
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
      })?;
      job.state = DdlJobState::Running;
      self.queue.submit(&job, &lease, budget).await?;
      let (commit_ts, next, gc_task_id, state_li) =
        match self.run_drop_index(meta, index_id, budget, abort).await {
          Ok(result) => result,
          Err(err) => {
            job.state = DdlJobState::Failed;
            let _ = self.queue.archive(&job, &lease, budget).await;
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
    let _ = self.queue.release(&lease, budget).await;
    outcome
  }

  /// Runs the reverse index state machine and schedules the orphaned range.
  async fn run_drop_index(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(u64, TableMeta, Option<u64>, Vec<IndexState>)> {
    let gc_task_id = None;
    let mut state_li = Vec::new();
    loop {
      let start_ts = self.backend().tso().await?;
      let (mut current, _ext_li) = read_required(self.backend(), meta, start_ts, budget).await?;
      let Some(index) = current.index(index_id).cloned() else {
        return Ok((start_ts, current, gc_task_id, state_li));
      };
      let next_state = match index.state {
        IndexState::Absent => {
          // The descriptor still carries an absent index, so persist its
          // removal instead of leaving disk and the report out of sync.
          current.index_li.retain(|item| item.index_id != index_id);
          let commit_ts = self.write_table_cas(&mut current, budget, abort).await?;
          return Ok((commit_ts, current, gc_task_id, state_li));
        }
        IndexState::Public | IndexState::WriteReorg => IndexState::WriteOnly,
        IndexState::WriteOnly => IndexState::DeleteOnly,
        IndexState::DeleteOnly => IndexState::Absent,
      };
      if next_state != IndexState::Absent {
        set_index_state(&mut current, index_id, next_state)?;
        self.write_table_cas(&mut current, budget, abort).await?;
        state_li.push(next_state);
        continue;
      }
      let (commit_ts, next, task_id) = self
        .finish_index_drop(meta, index_id, budget, abort)
        .await?;
      state_li.push(IndexState::Absent);
      return Ok((commit_ts, next, task_id, state_li));
    }
  }

  /// Runs the phase transitions of one job after its row is durable.
  async fn run_index_job<G: GinBackfillHost>(
    &self,
    build: IndexBuild<'_>,
    job: &mut DdlJob,
    lease: &ShardLease<'_, B>,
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
    } = build;
    let DdlCall { budget, abort } = call;
    let mut next = meta.clone();
    let index_id = index.index_id;
    let mut state = match next.index(index_id) {
      Some(existing) if existing.state == IndexState::Absent => {
        set_index_state(&mut next, index_id, IndexState::DeleteOnly)?;
        self.write_table_cas(&mut next, budget, abort).await?;
        IndexState::DeleteOnly
      }
      Some(existing) => existing.state,
      None => {
        let mut fresh = index.clone();
        fresh.state = IndexState::DeleteOnly;
        next.index_li.push(fresh);
        self.write_table_cas(&mut next, budget, abort).await?;
        IndexState::DeleteOnly
      }
    };
    if state == IndexState::Public {
      return Ok(CreateIndexReport {
        meta: next,
        commit_ts: 0,
        backfilled_n: 0,
        job_id: 0,
        shard: 0,
      });
    }
    if state == IndexState::DeleteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteOnly)?;
      self.write_table_cas(&mut next, budget, abort).await?;
      state = IndexState::WriteOnly;
    }
    if state == IndexState::WriteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteReorg)?;
      self.write_table_cas(&mut next, budget, abort).await?;
      state = IndexState::WriteReorg;
    }
    if state != IndexState::WriteReorg {
      return Err(Error::InvalidTable("index is not in an online-build state"));
    }
    let reorg_index = next
      .index(index_id)
      .ok_or(Error::InvalidTable("index disappeared from the descriptor"))?
      .clone();
    let store = TableStore::new(next.clone(), handle_col)?;
    let run = BackfillRun {
      batch,
      budget,
      abort,
    };
    let backfilled_n = match &reorg_index.kind {
      IndexKind::BTree => {
        let prefix = store.row_prefix();
        let projection = backfill_projection(&next, &reorg_index, &store)?;
        let spec = store.prepare_backfill(&reorg_index)?;
        let ctx = BackfillCtx {
          store: &store,
          index: &reorg_index,
          spec: &spec,
          prefix: &prefix,
          projection: &projection,
        };
        self.backfill_index(ctx, job, lease, run).await?
      }
      IndexKind::Hnsw { .. } => {
        self
          .backfill_hnsw(
            FamilyBuild {
              meta: &next,
              index: &reorg_index,
              store: &store,
            },
            job,
            lease,
            run,
          )
          .await?
      }
      IndexKind::Gin { .. } => {
        self
          .backfill_gin(
            FamilyBuild {
              meta: &next,
              index: &reorg_index,
              store: &store,
            },
            job,
            lease,
            run,
            gin,
          )
          .await?
      }
    };

    set_index_state(&mut next, index_id, IndexState::Public)?;
    let commit_ts = self.write_table_cas(&mut next, budget, abort).await?;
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
    ctx: BackfillCtx<'_>,
    job: &mut DdlJob,
    lease: &ShardLease<'_, B>,
    run: BackfillRun<'_>,
  ) -> Result<usize> {
    let BackfillRun {
      batch,
      budget,
      abort,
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
    let span = range_pair(&store.row_range());
    let mut scanned = 0_usize;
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
            busy_threshold_ms: 0,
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
        match commit_mutation_li_at(self.backend(), mutation_li, ts, budget).await {
          Ok(_) => {
            scanned = scanned.saturating_add(pair_li.len());
            applied_n = applied_n.saturating_add(pair_li.len() as u64);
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
        let Some((last, _)) = pair_li.last() else {
          break;
        };
        let next_cursor = successor(last);
        job.set_checkpoint(&JobCheckpoint {
          object_id: index.index_id.get(),
          cursor: next_cursor.clone(),
          applied_n,
        })?;
        self.queue.checkpoint(job, lease, budget).await?;
        cursor = next_cursor;
        if !task_end.is_empty() && cursor >= task_end {
          break;
        }
        maybe_yield().await;
      }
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
      let handle = Handle::from_pk_tuple(pk_tuple);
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
  async fn rollback_index(
    &self,
    meta: &TableMeta,
    index_id: IndexId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    loop {
      let start_ts = self.backend().tso().await?;
      let Some((mut current, _ext_li)) = read_table_at(
        self.backend(),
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
        self.write_table_cas(&mut current, budget, abort).await?;
        continue;
      }
      self
        .finish_index_drop(meta, index_id, budget, abort)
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
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(u64, TableMeta, Option<u64>)> {
    let (commit_ts, current, task_id, ver) = self
      .retry_schema_cas(budget, |start_ts| async move {
        let (mut current, ext_li) = read_required(self.backend(), meta, start_ts, budget).await?;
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
        let range = range_pair(&index_scope_range(
          current.phys_table_id,
          index_key_id,
          current.scope_id,
        ));
        current.index_li.retain(|item| item.index_id != index_id);
        current.table_version = current.table_version.saturating_add(1);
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
          vec![range],
        );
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
          MutationEntry::put(&obj, &current.encode_with_ext(self.catalog_epoch, &ext_li)?)
            .with_assertion(Assertion::Exist),
        );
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
