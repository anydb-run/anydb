//! Online `CREATE INDEX` phases, unique-key validation and failed-build cleanup.

use std::time::Instant;

use anydb_base::{ColId, IndexId, ScopeId, TimeoutBudget, TimeoutKind, tso_physical_ms};
use anydb_catalog::{IndexMeta, IndexState, SchemaDiffKind, TableMeta, obj_key};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;

/// One scanned row key/value pair.
type RowPair = (Vec<u8>, Vec<u8>);
use anydb_index::{Handle, IndexSpec, Maintainer, Row};
use anydb_store::{TableStore, index_scope_range};
use hio::maybe_yield;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use super::{
  CreateIndexReport, DdlExecutor, decode_projected, is_retryable_write, read_table_at,
  same_index_definition, set_index_state, successor,
};
use crate::{
  error::{Error, Result},
  gc::{GcTask, range_pair},
  job::{DdlJob, DdlJobState, DdlKind, commit_mutation_li, commit_mutation_li_at},
};

impl<B: KvClient> DdlExecutor<B> {
  /// Builds one secondary index online through the four forward-only phases.
  pub async fn create_index(
    &mut self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    budget: TimeoutBudget,
  ) -> Result<CreateIndexReport> {
    super::validate_table(meta)?;
    super::validate_column_li(meta)?;
    if batch == 0 {
      return Err(Error::InvalidTable("backfill batch must be non-zero"));
    }
    if let Some(existing) = meta.index(index.index_id) {
      if existing.state.is_public() {
        return Err(Error::InvalidTable("index already exists"));
      }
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
    let shard = self.job_shard(meta.tenant_id.get());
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
    job.payload = index.index_id.get().to_be_bytes().to_vec();
    job.state = DdlJobState::Running;
    self.put_job(&job, budget).await?;
    match self
      .create_index_phase(meta, index.clone(), handle_col, batch, budget)
      .await
    {
      Ok(mut report) => {
        job.state = DdlJobState::Done;
        self.archive_job(&job, budget).await?;
        report.job_id = job.job_id;
        report.shard = shard;
        Ok(report)
      }
      Err(err) => {
        if let Err(rollback) = self.rollback_index(meta, index.index_id, budget).await {
          log::warn!("index rollback failed: {rollback}");
        }
        job.state = DdlJobState::Failed;
        if let Err(archive) = self.archive_job(&job, budget).await {
          log::warn!("failed DDL job could not be archived: {archive}");
        }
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
        self.write_table_cas(&mut next, budget).await?;
        IndexState::DeleteOnly
      }
      Some(existing) => existing.state,
      None => {
        let mut fresh = index;
        fresh.state = IndexState::DeleteOnly;
        next.index_li.push(fresh);
        self.write_table_cas(&mut next, budget).await?;
        IndexState::DeleteOnly
      }
    };

    if state == IndexState::DeleteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteOnly)?;
      self.write_table_cas(&mut next, budget).await?;
      state = IndexState::WriteOnly;
    }
    if state == IndexState::WriteOnly {
      set_index_state(&mut next, index_id, IndexState::WriteReorg)?;
      self.write_table_cas(&mut next, budget).await?;
      state = IndexState::WriteReorg;
    }
    if state != IndexState::WriteReorg {
      return Err(Error::InvalidTable("index is not in an online-build state"));
    }
    let reorg_index = next
      .index(index_id)
      .ok_or(Error::InvalidTable("index disappeared from the descriptor"))?
      .clone();
    let abort = super::detached_abort();
    let run = BackfillRun {
      batch,
      budget,
      abort: &abort,
    };
    let backfilled_n = self
      .backfill_index(&next, &reorg_index, handle_col, run)
      .await?;

    set_index_state(&mut next, index_id, IndexState::Public)?;
    let commit_ts = self.write_table_cas(&mut next, budget).await?;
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
    run: BackfillRun<'_>,
  ) -> Result<usize> {
    let BackfillRun {
      batch,
      budget,
      abort,
    } = run;
    let store = TableStore::new(meta.clone(), handle_col)?;
    let prefix = store.row_prefix();
    let projection = backfill_projection(meta, index, &store)?;
    let spec = store.prepare_backfill(index)?;
    let span = super::range_pair(&store.row_range());
    let mut scanned = 0_usize;
    for (task_begin, task_end) in self.backfill_task_li(&span) {
      let mut cursor = task_begin;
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
              store: &store,
              index,
              spec: &spec,
              prefix: &prefix,
              projection: &projection,
            },
            ts,
            &pair_li,
            budget,
          )
          .await?;
        match commit_mutation_li_at(self.backend(), mutation_li, ts, budget).await {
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
        let Some((last, _)) = pair_li.last() else {
          break;
        };
        cursor = successor(last);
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
  async fn rollback_index(
    &mut self,
    meta: &TableMeta,
    index_id: IndexId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend().tso().await?;
    let Some((mut current, ext_li)) = read_table_at(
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
    if index.state == IndexState::Absent {
      return Ok(());
    }
    let index_key_id =
      i64::try_from(index_id.get()).map_err(|_| Error::InvalidTable("index id overflows"))?;
    let scope = current.scope_id;
    let range = range_pair(&index_scope_range(
      current.phys_table_id,
      index_key_id,
      scope,
    ));
    if range.0 < range.1 {
      let task_id = self
        .next_task_id(
          current.tenant_id.get(),
          current.db_id.get(),
          start_ts,
          budget,
        )
        .await?;
      let mut task = GcTask::new(
        task_id,
        current.tenant_id.get(),
        start_ts,
        current.phys_table_id,
        scope.map(ScopeId::get),
        vec![range],
      );
      let key = anydb_catalog::gc_task_key(task.tenant_id, task.task_id);
      let commit_ts = commit_mutation_li(
        self.backend(),
        vec![MutationEntry::put(&key, &task.encode()?).with_assertion(Assertion::NotExist)],
        budget,
      )
      .await?;
      task.drop_ts = commit_ts;
      let _ = self.gc.persist(self.backend(), &task, budget).await;
    }
    for state in [
      IndexState::WriteOnly,
      IndexState::DeleteOnly,
      IndexState::Absent,
    ] {
      set_index_state(&mut current, index_id, state)?;
      let obj = obj_key(
        current.tenant_id.get(),
        current.db_id.get(),
        current.schema_id.get(),
        current.table_id.get(),
      );
      let ver_ts = self.backend().tso().await?;
      let (ver, mut mutation_li) = self
        .schema_mutation_li(&current, ver_ts, SchemaDiffKind::Alter, budget)
        .await?;
      mutation_li.push(
        MutationEntry::put(&obj, &current.encode_with_ext(self.catalog_epoch, &ext_li)?)
          .with_assertion(Assertion::Exist),
      );
      commit_mutation_li_at(self.backend(), mutation_li, ver_ts, budget).await?;
      let abort = super::detached_abort();
      self.wait_schema_convergence(ver, budget, &abort).await?;
    }
    Ok(())
  }
}

/// Borrowed inputs of one backfill batch.
/// One bounded index backfill run: page size, deadline and cancellation.
struct BackfillRun<'a> {
  batch: u32,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

struct BackfillCtx<'a> {
  store: &'a TableStore,
  index: &'a IndexMeta,
  spec: &'a IndexSpec,
  prefix: &'a [u8],
  projection: &'a [ColId],
}

/// Projection a backfill actually needs.
fn backfill_projection(
  meta: &TableMeta,
  index: &IndexMeta,
  store: &TableStore,
) -> Result<Vec<ColId>> {
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return Ok(store.full_projection());
  }
  let mut out = Vec::with_capacity(index.key_col_li.len() + index.include_col_li.len());
  for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
    if meta.column(*column).is_none() {
      return Err(Error::InvalidTable("index column is not part of the table"));
    }
    if !out.contains(column) {
      out.push(*column);
    }
  }
  out.sort_unstable_by_key(|column| column.get());
  Ok(out)
}
