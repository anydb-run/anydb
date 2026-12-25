//! Online and caller-transaction `CREATE INDEX` entry points.

use std::time::Instant;

use anydb_base::{ColId, KeyRange as BaseKeyRange, TimeoutBudget, TimeoutKind};
use anydb_catalog::{
  CatalogMutation, CatalogOp, IndexKind, IndexMeta, IndexState, SchemaDiffKind, SchemaPublishReq,
  SchemaVerState, TableMeta, handle_col, obj_key, schema_publish_li, schema_ver_key,
};
use anydb_index::Error as IndexError;
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore, KvTxn, WriteCond};
use anydb_store::{Error as StoreError, LocalKeyState, SqlTxn, TableStore};
use anydb_tuple::RowKeyAad;
use hio::maybe_yield;
use ordkey::next_key;

use super::{
  CreateIndexReport, DdlCall, DdlExecutor, GinBackfillHost, HnswBuildCall, HnswBuildTarget,
  IndexBuildReq, NoGinHost, SafePointReq, TxnIndexReq, detached_abort,
  index::{ResumeIndexCall, cleanup_budget},
  index_build::{HnswUsageLog, IndexBuild, backfill_projection, validate_build},
  validate_column_li, validate_same_identity, validate_table,
};
use crate::{
  error::{Error, Result, budget_deadline, hlc_to_tso_u64, tso_to_hlc_u64},
  gc::SafePointPlane,
  job::{DdlJob, DdlJobState, DdlKind, JobCheckpoint},
};

/// Rows decoded between cooperative cancellation checks during in-txn backfill.
const TXN_ABORT_CHECK_STRIDE: usize = 64;

/// Inputs of one online index build call.
struct CreateIndexCall<'a> {
  meta: &'a TableMeta,
  index: IndexMeta,
  handle_col: ColId,
  batch: u32,
  usage_log: Option<&'a HnswUsageLog>,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Resumes one claimed `CREATE INDEX` job from its durable cursor.
  pub async fn resume_index<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq {
      safe_point,
      req: call,
    } = req;
    self
      .resume_index_with_gin(
        meta,
        job,
        handle_col,
        batch,
        SafePointReq {
          safe_point,
          req: IndexBuildReq {
            call,
            gin: &mut NoGinHost,
          },
        },
      )
      .await
  }

  /// Resumes one claimed `CREATE INDEX` job with a host-owned GIN builder.
  pub async fn resume_index_with_gin<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    job: &mut DdlJob,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .resume_index_inner(
        ResumeIndexCall {
          meta,
          job,
          handle_col,
          batch,
          preserve_on_abort: false,
        },
        safe_point,
        req,
      )
      .await
  }

  /// Builds and publishes one plain B-tree index inside the caller's open [`SqlTxn`].
  ///
  /// Both the table scan (merging uncommitted overlay rows and flushed chunks)
  /// and the index/catalog writes execute inside `txn` under an internal
  /// savepoint and a table-level write fence, so mid-backfill failures roll
  /// back cleanly without polluting `txn` and concurrent DML writers never
  /// commit unseen rows into a `Public` index.
  pub async fn create_index_in_txn(
    &self,
    txn: &mut SqlTxn<B>,
    req: TxnIndexReq<'_>,
    call: DdlCall<'_>,
  ) -> Result<CreateIndexReport> {
    let TxnIndexReq {
      meta,
      mut index,
      handle_col,
      batch,
    } = req;
    let DdlCall { budget, abort } = call;
    if abort.is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(Error::Timeout(kind));
    }
    if txn.is_flushed() {
      return Err(Error::Unsupported(
        "in-transaction index backfill cannot run after a pipelined flush",
      ));
    }
    validate_table(meta)?;
    validate_column_li(meta)?;
    validate_build(meta, &index, handle_col, batch)?;
    if !matches!(index.kind, IndexKind::BTree) {
      return Err(Error::Unsupported(
        "in-transaction index backfill supports B-tree indexes only",
      ));
    }
    let pinned_rc_snapshot = txn.isolation().is_read_committed() && !txn.has_stmt_snapshot();
    if pinned_rc_snapshot {
      txn.begin_stmt_snapshot().await.map_err(map_txn_store_err)?;
    }
    let scan_ts = txn.stmt_read_ts();
    let sp_name = format!("__anydb_ddl_idx_sp_{}", txn.depth());
    if let Err(err) = txn.savepoint(&sp_name).map_err(map_txn_store_err) {
      if pinned_rc_snapshot {
        txn.end_stmt_snapshot();
      }
      return Err(err);
    }

    let outcome: Result<CreateIndexReport> = async {
      let obj = obj_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      );
      let raw = txn
        .get(&obj)
        .await
        .map_err(map_txn_store_err)?
        .ok_or(Error::TableNotFound(meta.table_id.get()))?;
      let (mut current, ext_li, epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
      self.observe_catalog_epoch(current.org_id, current.db_id, epoch);
      validate_same_identity(&current, meta)?;
      validate_table(&current)?;
      validate_column_li(&current)?;
      if current.index(index.index_id).is_some()
        || current
          .index_li
          .iter()
          .any(|existing| existing.name == index.name)
      {
        return Err(Error::InvalidTable("index already exists"));
      }
      for column in index.key_col_li.iter().chain(index.include_col_li.iter()) {
        let Some(col) = current.column(*column) else {
          return Err(Error::InvalidTable("index column is not part of the table"));
        };
        if col.dropped {
          return Err(Error::InvalidTable("cannot index a dropped column"));
        }
      }

      txn
        .track_ddl_table_fence(current.phys_table_id, scan_ts)
        .map_err(map_txn_store_err)?;

      index.state = IndexState::Public;
      let store = TableStore::new(current.clone(), handle_col).map_err(map_txn_store_err)?;
      let spec = store.prepare_backfill(&index).map_err(map_txn_store_err)?;
      let projection = backfill_projection(&current, &index, &store)?;
      let keyspace_id = txn.keyspace_id();
      let before_write_byte = txn.usage_pending().write_byte;
      let (mut cursor, end) = store.row_range().to_kv_bounds();
      let mut backfilled_n = 0_usize;
      let batch_usize = usize::try_from(batch).unwrap_or(usize::MAX);
      loop {
        if abort.is_aborted() {
          return Err(Error::Timeout(TimeoutKind::Statement));
        }
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        if !end.is_empty() && cursor >= end {
          break;
        }
        let pair_li = txn
          .scan_scoped(current.phys_table_id, (&cursor, &end), batch, false)
          .await
          .map_err(map_txn_store_err)?;
        if pair_li.is_empty() {
          break;
        }
        let page_len = pair_li.len();
        let last_key = pair_li
          .last()
          .map(|(key, _)| key.clone())
          .ok_or(Error::InvalidTable("backfill scan lost its last key"))?;
        let mut row_li = Vec::with_capacity(page_len);
        for (pos, (raw_key, raw_val)) in pair_li.into_iter().enumerate() {
          if pos % TXN_ABORT_CHECK_STRIDE == 0 && abort.is_aborted() {
            return Err(Error::Timeout(TimeoutKind::Statement));
          }
          let handle = store
            .decode_row_handle(&raw_key)
            .map_err(map_txn_store_err)?;
          let aad = RowKeyAad::new(keyspace_id, &raw_key);
          let value_li = store
            .decode_projected(&raw_val, &projection, aad)
            .map_err(map_txn_store_err)?;
          row_li.push((handle, value_li));
        }
        backfilled_n = backfilled_n.saturating_add(page_len);
        store
          .backfill_index_page(txn, &spec, &projection, row_li)
          .await
          .map_err(map_txn_store_err)?;
        if page_len < batch_usize {
          break;
        }
        cursor = next_key(&last_key);
        maybe_yield().await;
      }
      let backfilled_byte = txn
        .usage_pending()
        .write_byte
        .saturating_sub(before_write_byte);

      verify_committed_row_range_unchanged(
        &self.backend,
        store.row_range(),
        scan_ts,
        batch,
        budget,
      )
      .await?;

      current.index_li.push(index);
      current.table_version = current.table_version.saturating_add(1);
      let ver_key = schema_ver_key(current.org_id.get(), current.db_id.get());
      let db_raw = txn.get(&ver_key).await.map_err(map_txn_store_err)?;
      let state = SchemaVerState::decode(db_raw.as_deref())?;
      let publish = schema_publish_li(SchemaPublishReq {
        org_id: current.org_id,
        db_id: current.db_id,
        schema_id: current.schema_id,
        table_id: current.table_id,
        kind: SchemaDiffKind::Alter,
        start_ts: txn.start_ts(),
        state,
      })?;
      for mutation in &publish.mutation_li {
        apply_catalog_mutation_in_sql_txn(txn, mutation).map_err(map_txn_store_err)?;
      }
      let encoded =
        current.encode_with_ext(self.catalog_epoch(current.org_id, current.db_id), &ext_li)?;
      let obj_mutation = CatalogMutation::put(&obj, &encoded).with_cond(WriteCond::IfPresent);
      apply_catalog_mutation_in_sql_txn(txn, &obj_mutation).map_err(map_txn_store_err)?;
      txn
        .put_ddl_table_fence(current.phys_table_id, current.table_version)
        .map_err(map_txn_store_err)?;

      Ok(CreateIndexReport {
        meta: current,
        commit_ts: 0,
        backfilled_n,
        backfilled_byte,
        job_id: 0,
        shard: 0,
      })
    }
    .await;

    if pinned_rc_snapshot {
      txn.end_stmt_snapshot();
    }
    match outcome {
      Ok(report) => {
        txn.release_savepoint(&sp_name).map_err(map_txn_store_err)?;
        Ok(report)
      }
      Err(err) => {
        if let Err(rb_err) = txn.rollback_to_savepoint(&sp_name).await {
          log::warn!("in-txn index backfill savepoint rollback failed: {rb_err}");
        } else if let Err(rel_err) = txn.release_savepoint(&sp_name) {
          log::warn!("in-txn index backfill savepoint release failed: {rel_err}");
        }
        Err(err)
      }
    }
  }

  /// Builds one secondary index online through the forward-only phases.
  pub async fn create_index<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, DdlCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq {
      safe_point,
      req: call,
    } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        call,
        &mut NoGinHost,
        None,
        safe_point,
      )
      .await
  }

  /// Builds one secondary index with a host-owned GIN builder.
  pub async fn create_index_with_gin<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, IndexBuildReq<'_, G>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    let IndexBuildReq { call, gin } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        call,
        gin,
        None,
        safe_point,
      )
      .await
  }

  /// Builds one partitioned HNSW index into an explicit physical key space.
  ///
  /// Every leaf partition stores its historical rows in the parent physical
  /// graph, so the caller passes the parent identity here instead of letting
  /// the executor derive it from the leaf descriptor.
  pub async fn create_index_hnsw<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    handle_col: ColId,
    batch: u32,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col,
          batch,
          usage_log: None,
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        safe_point,
      )
      .await
  }

  /// Builds one HNSW index while collecting signed graph byte deltas for both
  /// successful and failed builds.
  pub async fn create_index_hnsw_observed<P: SafePointPlane>(
    &self,
    meta: &TableMeta,
    index: IndexMeta,
    req: SafePointReq<'_, HnswBuildCall<'_>, P>,
    usage_log: &HnswUsageLog,
  ) -> Result<CreateIndexReport> {
    let SafePointReq { safe_point, req } = req;
    self
      .create_index_inner(
        CreateIndexCall {
          meta,
          index,
          handle_col: handle_col(meta),
          batch: 1_024,
          usage_log: Some(usage_log),
        },
        req.call,
        &mut NoGinHost,
        Some(req.target),
        safe_point,
      )
      .await
  }

  /// Runs one online index build with an explicit GC safe-point barrier and
  /// optional HNSW physical target.
  async fn create_index_inner<G: GinBackfillHost, P: SafePointPlane>(
    &self,
    spec: CreateIndexCall<'_>,
    call: DdlCall<'_>,
    gin: &mut G,
    hnsw_target: Option<HnswBuildTarget>,
    safe_point: &P,
  ) -> Result<CreateIndexReport> {
    let CreateIndexCall {
      meta,
      index,
      handle_col,
      batch,
      usage_log,
    } = spec;
    let DdlCall { budget, .. } = call;
    validate_table(meta)?;
    validate_column_li(meta)?;
    validate_build(meta, &index, handle_col, batch)?;
    if matches!(index.kind, IndexKind::Gin { .. }) {
      gin.validate()?;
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
    let shard = lease.shard();
    let outcome = async {
      let deadline = budget_deadline(budget)?;
      let probe = self.backend().begin(deadline).await?;
      let start_ts = hlc_to_tso_u64(probe.start_ts());
      let _ = probe.rollback().await;
      let start_ts = start_ts?;
      let raw_id = self
        .alloc
        .next_ddl_job_id(meta.org_id, anydb_base::tso_physical_ms(start_ts), budget)
        .await?;
      let job_id = u64::try_from(raw_id).map_err(|_| Error::InvalidTable("DDL job id overflow"))?;
      let mut job = DdlJob::new(
        job_id,
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
        DdlKind::CreateIndex,
      );
      job.set_checkpoint(&JobCheckpoint {
        object_id: index.index_id.get(),
        cursor: Vec::new(),
        applied_n: 0,
        index: Some(index.clone()),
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
            hnsw_target,
            safe_point: Some(safe_point),
            usage_log,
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
        // The shard now belongs to another worker that may be resuming this
        // build; rolling back would delete the index it is still building and
        // archiving would hide its active job row.
        Err(Error::LeaseLost) => Err(Error::LeaseLost),
        Err(err) => {
          // The statement budget that failed the build is usually expired by
          // now; the rollback and the archive must run on a fresh budget or a
          // half-built index stays pinned in its last phase.
          let cleanup_abort = detached_abort();
          let cleanup = DdlCall {
            budget: cleanup_budget(),
            abort: &cleanup_abort,
          };
          if let Err(rollback) = self
            .rollback_index(meta, index.index_id, &lease, cleanup, hnsw_target)
            .await
          {
            log::warn!("index rollback failed: {rollback}");
          }
          job.state = DdlJobState::Failed;
          if let Err(archive) = self.queue.archive(&job, &lease, cleanup_budget()).await {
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
          log::warn!("DDL lease release failed after a failed index build: {release}");
          Err(err)
        }
      },
    }
  }
}

/// Applies one catalog mutation inside a caller's [`SqlTxn`] without losing
/// prior local preconditions.
fn apply_catalog_mutation_in_sql_txn<B: KvStore>(
  txn: &mut SqlTxn<B>,
  mutation: &CatalogMutation,
) -> anydb_store::Result<()> {
  let local = txn.local_key_state(&mutation.key);
  let drop_cond = local == LocalKeyState::Occupied
    || (local == LocalKeyState::Deleted && mutation.cond == WriteCond::IfAbsent);
  match &mutation.op {
    CatalogOp::Put(val) => {
      if drop_cond || mutation.cond == WriteCond::None {
        txn.put(&mutation.key, val)
      } else {
        txn.put_with_cond(&mutation.key, val, mutation.cond)
      }
    }
    CatalogOp::Delete => {
      if drop_cond || mutation.cond == WriteCond::None {
        txn.delete(&mutation.key)
      } else {
        txn.delete_with_cond(&mutation.key, mutation.cond)
      }
    }
    CatalogOp::Lock | CatalogOp::SharedLock => Err(StoreError::Unsupported(
      "lock catalog op is unsupported inside SqlTxn",
    )),
  }
}

/// Maps storage failures from an in-transaction backfill onto DDL errors.
fn map_txn_store_err(err: StoreError) -> Error {
  match err {
    StoreError::Index(IndexError::UniqueViolation(id)) => Error::UniqueViolation(id.get()),
    StoreError::Timeout(kind) => Error::Timeout(kind),
    other => Error::from(other),
  }
}

/// Verifies committed rows in `range` did not change between `scan_ts` and latest.
async fn verify_committed_row_range_unchanged<B: KvStore>(
  backend: &B,
  range: BaseKeyRange,
  scan_ts: u64,
  batch: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  let (mut cursor, end) = range.to_kv_bounds();
  let page_limit = usize::try_from(batch).unwrap_or(1_024).clamp(1, 1_024);
  let scan_hlc = tso_to_hlc_u64(scan_ts);
  loop {
    if !end.is_empty() && cursor >= end {
      break;
    }
    let deadline = budget_deadline(budget)?;
    let kv_range = KvKeyRange::forward(cursor.as_slice(), end.as_slice(), page_limit);
    let at_scan = backend.scan(&kv_range, Some(scan_hlc), deadline).await?;
    let at_latest = backend.scan(&kv_range, None, deadline).await?;
    if at_scan != at_latest {
      return Err(Error::from(StoreError::Serialization(
        "concurrent table write committed before index build",
      )));
    }
    if at_scan.len() < page_limit {
      break;
    }
    let Some(last) = at_scan.last() else {
      break;
    };
    let next = next_key(&last.key);
    if (!end.is_empty() && next.as_slice() >= end.as_slice()) || next <= cursor {
      break;
    }
    cursor = next;
  }
  Ok(())
}
