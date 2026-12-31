//! Online HNSW vector-index backfill.

use anydb_base::{ColId, OwnedDatum, TimeoutKind, hio_ctrl::cas_backoff_wait, hlc_to_tso_u64};
use anydb_catalog::{CatalogMutation, IndexMeta, TableMeta, is_cas_conflict};
use anydb_index::{
  DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M, Error as IndexError, Handle, KvHnsw, KvHnswIndex,
  NodeWrite, VectorMetric,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::{DeadlineMs, SqlType};
use anydb_store::TableStore;
use anydb_tuple::RowKeyAad;
use hio_exec::maybe_yield;
use ordkey::next_key;

use super::{
  CheckpointCadence, DdlExecutor, HnswBuildTarget,
  family::FamilyBuild,
  index_build::{BackfillRun, HnswUsageLog},
  safepoint::KvBackfillBarrier,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::{DdlJob, JobCheckpoint, TableLease},
};

/// Cache capacity of one online HNSW build.
const HNSW_BUILD_CACHE_CAP: usize = 4_096;
/// Adjacency nodes merged by one bounded `flush_delta` round.
const HNSW_FLUSH_BATCH: usize = 256;
/// Conditional-update attempts of one HNSW backfill page.
const HNSW_PAGE_RETRY_MAX: u32 = 16;

/// Backfill batch inputs plus the collector for committed graph byte deltas.
pub(super) struct HnswBackfillRun<'a, P: SafePointPlane> {
  pub(super) run: BackfillRun<'a, P>,
  pub(super) usage_log: Option<&'a HnswUsageLog>,
}

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Backfills one HNSW index from the table snapshot.
  ///
  /// The build writes vector, adjacency and queue rows under the index prefix
  /// and finally merges every queued node into the persisted graph, so the
  /// index is searchable as soon as a builder becomes `Public`.
  pub(super) async fn backfill_hnsw<P: SafePointPlane>(
    &self,
    build: FamilyBuild<'_>,
    target: Option<HnswBuildTarget>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    run: HnswBackfillRun<'_, P>,
  ) -> Result<(usize, u64)> {
    let FamilyBuild { meta, index, store } = build;
    let HnswBackfillRun { run, usage_log } = run;
    let BackfillRun {
      batch,
      budget,
      abort,
      safe_point,
    } = run;
    // Every page reads the same snapshot timestamp; the optional barrier pins
    // history there until the build finishes.
    let deadline = budget.effective_deadline_checked()?;
    let probe = self.backend().begin(deadline).await?;
    let read_hlc = probe.start_ts();
    let read_ts = hlc_to_tso_u64(read_hlc);
    let _ = probe.rollback().await;
    let read_ts = read_ts?;
    let col_id = hnsw_key_column(meta, index)?;
    let phys_table_id = target.map_or(meta.phys_table_id, |target| target.phys_table_id);
    let spec = KvHnsw {
      phys_table_id,
      index_id: index.index_id,
    };
    let (metric, m, ef_construction) = hnsw_build_params(index)?;
    let mut vector_index =
      KvHnswIndex::new(self.backend().clone(), spec, metric, HNSW_BUILD_CACHE_CAP)?
        .with_hnsw_params(m, ef_construction);
    let mut barrier = match safe_point {
      Some(safe_point) => {
        let nonce = self.next_task_id(read_ts, budget).await?;
        Some(
          KvBackfillBarrier::arm(
            self.backend(),
            safe_point,
            self.keyspace(),
            (read_ts, nonce),
            budget,
          )
          .await?,
        )
      }
      None => None,
    };
    let result = async {
      let checkpoint = job.checkpoint()?;
      let start_cursor = checkpoint.cursor;
      let mut applied_n = checkpoint.applied_n;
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
        loop {
          if abort.is_aborted() {
            return Err(Error::Timeout(TimeoutKind::Statement));
          }
          if let Some(kind) = budget.expired_kind_now() {
            return Err(Error::Timeout(kind));
          }
          let deadline = budget.effective_deadline_checked()?;
          let used = effective;
          let pair_li = self
            .backend()
            .scan(
              &KeyRange::forward(cursor.clone(), task_end.clone(), used as usize),
              Some(read_hlc),
              deadline,
            )
            .await?;
          if pair_li.is_empty() {
            break;
          }
          // Graph nodes are written outside the executor transaction, so prove
          // the lease before every page and again before merging the delta.
          lease.renew(budget).await?;
          if let Some(barrier) = barrier.as_mut() {
            barrier.renew_if_due(budget).await?;
          }
          let keyspace_id = self.keyspace().id();
          let mut row_li = Vec::with_capacity(pair_li.len());
          for pair in &pair_li {
            // A NULL vector has no graph node, but it still advances the scan
            // cursor exactly like any other row.
            let aad = RowKeyAad::new(keyspace_id, &pair.key);
            let vector = match store
              .decode_projected(&pair.val, &[col_id], aad)?
              .into_iter()
              .next()
            {
              Some(OwnedDatum::Vector(vector)) => vector,
              Some(OwnedDatum::Null) => continue,
              _ => return Err(Error::InvalidTable("hnsw key column is not a vector")),
            };
            let handle = store.decode_row_handle(&pair.key)?;
            row_li.push((handle, vector));
          }
          let mut attempt = 0_u32;
          loop {
            let deadline = budget.effective_deadline_checked()?;
            let txn = self.backend().begin(deadline).await?;
            let start_hlc = txn.start_ts();
            // Re-read the main rows inside `txn` and fence the same
            // transaction with same-value main-row writes. A concurrent DML
            // commit then conflicts with the graph write instead of being
            // overwritten by a stale backfill vector or resurrecting a delete.
            let prep: Result<_> = async {
              let current_li = self
                .current_hnsw_row_li(&txn, store, col_id, &row_li, deadline)
                .await?;
              let mut write_li = Vec::with_capacity(current_li.len());
              let mut extra_li = Vec::with_capacity(current_li.len());
              for (handle, vector, mutation) in current_li {
                // Bind the same handle mapping used by the DML write path.
                let node = vector_index.bind_node_at(handle, start_hlc, budget).await?;
                write_li.push(NodeWrite {
                  node,
                  vector,
                  neighbor_li: &[],
                });
                extra_li.push(mutation);
              }
              Ok((write_li, extra_li))
            }
            .await;
            let (write_li, extra_li) = match prep {
              Ok(ok) => ok,
              Err(err) => {
                let _ = txn.rollback().await;
                return Err(err);
              }
            };
            match vector_index
              .put_and_enqueue_batch_at(&write_li, extra_li, txn, budget)
              .await
            {
              Ok(()) => break,
              Err(err) if is_hnsw_conflict(&err) && attempt + 1 < HNSW_PAGE_RETRY_MAX => {
                cas_backoff_wait(attempt, budget.effective_deadline())
                  .await
                  .map_err(|err| budget.backoff_error(err))?;
                attempt = attempt.saturating_add(1);
              }
              Err(err) => return Err(err.into()),
            }
          }
          scanned = scanned.saturating_add(pair_li.len());
          applied_n = applied_n.saturating_add(pair_li.len() as u64);
          effective = used.saturating_mul(2).min(batch);
          let Some(last) = pair_li.last() else {
            break;
          };
          let next_cursor = next_key(&last.key);
          job.set_checkpoint(&JobCheckpoint {
            object_id: index.index_id.get(),
            cursor: next_cursor.clone(),
            applied_n,
            index: Some(index.clone()),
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
        self.queue.checkpoint(job, lease, budget).await?;
      }
      loop {
        if abort.is_aborted() {
          return Err(Error::Timeout(TimeoutKind::Statement));
        }
        if let Some(kind) = budget.expired_kind_now() {
          return Err(Error::Timeout(kind));
        }
        lease.renew(budget).await?;
        if let Some(barrier) = barrier.as_mut() {
          barrier.renew_if_due(budget).await?;
        }
        if vector_index.flush_delta(HNSW_FLUSH_BATCH, budget).await? == 0 {
          break;
        }
        maybe_yield().await;
      }
      Ok(scanned)
    }
    .await;
    let released = match barrier {
      Some(barrier) => barrier.release().await,
      None => Ok(()),
    };
    let (usage_delta, usage_commit_ts) = vector_index.take_usage_delta();
    if usage_delta != 0
      && let Some(log) = usage_log
    {
      log.borrow_mut().push((usage_delta, usage_commit_ts));
    }
    let usage_byte = if usage_delta > 0 {
      u64::try_from(usage_delta).unwrap_or(u64::MAX)
    } else {
      0
    };
    match (result, released) {
      (Ok(scanned), Ok(())) => Ok((scanned, usage_byte)),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }

  /// Keeps snapshot rows whose current main-table row still carries the vector.
  async fn current_hnsw_row_li<'a>(
    &self,
    txn: &B::Txn,
    store: &TableStore,
    col_id: ColId,
    row_li: &'a [(Handle, Vec<f32>)],
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<(&'a Handle, &'a [f32], CatalogMutation)>> {
    if row_li.is_empty() {
      return Ok(Vec::new());
    }
    let keyspace_id = self.keyspace().id();
    let key_li: Vec<Vec<u8>> = row_li
      .iter()
      .map(|(handle, _)| store.row_key(handle))
      .collect();
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    let raw_li = txn.batch_get(&key_ref_li, deadline).await?;
    let mut keep_li = Vec::with_capacity(row_li.len());
    for (((handle, vector), key), raw) in row_li.iter().zip(key_li).zip(raw_li) {
      let Some(raw) = raw else {
        continue;
      };
      let value_li = store.decode_projected(&raw, &[col_id], RowKeyAad::new(keyspace_id, &key))?;
      if let Some(OwnedDatum::Vector(current)) = value_li.into_iter().next()
        && current.as_slice() == vector.as_slice()
      {
        keep_li.push((
          handle,
          vector.as_slice(),
          CatalogMutation::put_owned(key, raw),
        ));
      }
    }
    Ok(keep_li)
  }
}

/// Whether one HNSW graph write failure is an optimistic conflict.
fn is_hnsw_conflict(err: &IndexError) -> bool {
  matches!(err, IndexError::Kv(kv) if is_cas_conflict(kv))
}

/// Validates the single vector key column of one HNSW index.
fn hnsw_key_column(meta: &TableMeta, index: &IndexMeta) -> Result<ColId> {
  if index.unique {
    return Err(Error::Unsupported("hnsw index cannot be unique"));
  }
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return Err(Error::Unsupported(
      "hnsw index does not support expressions or predicates",
    ));
  }
  let [col_id] = index.key_col_li.as_slice() else {
    return Err(Error::Unsupported(
      "hnsw index requires exactly one vector key column",
    ));
  };
  let column = meta
    .column(*col_id)
    .ok_or(Error::InvalidTable("index column is not part of the table"))?;
  if column.pg_type != SqlType::Vector {
    return Err(Error::Unsupported(
      "hnsw key column must be a vector column",
    ));
  }
  Ok(*col_id)
}

/// Resolves the persisted distance metric and construction parameters.
fn hnsw_build_params(index: &IndexMeta) -> Result<(VectorMetric, usize, usize)> {
  if index.kind.raw().is_empty() {
    return Ok((
      hnsw_metric(index),
      DEFAULT_HNSW_M,
      DEFAULT_HNSW_EF_CONSTRUCTION,
    ));
  }
  let stored = anydb_index::decode_hnsw_kind_raw(index.kind.raw())?;
  Ok((
    stored.config.metric,
    stored.config.m,
    stored.config.ef_construction,
  ))
}

/// Distance kernel declared by the key operator class.
fn hnsw_metric(index: &IndexMeta) -> VectorMetric {
  let opclass = index
    .key_attr_li
    .first()
    .map(|attr| attr.opclass.to_ascii_lowercase())
    .unwrap_or_default();
  if opclass.contains("cosine") {
    VectorMetric::Cosine
  } else if opclass.contains("ip") {
    VectorMetric::InnerProduct
  } else {
    VectorMetric::L2
  }
}
