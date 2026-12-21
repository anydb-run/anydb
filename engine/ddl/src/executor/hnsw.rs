//! Online HNSW vector-index backfill.

use std::time::Instant;

use anydb_base::{
  ColId, OwnedDatum, SqlType, TimeoutBudget, TimeoutKind, cas_backoff_wait,
};
use anydb_catalog::{IndexMeta, TableMeta, is_cas_conflict};
use anydb_index::{Error as IndexError, Handle, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_kv::{GcPd, GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_store::{RowKeyAad, TableStore};
use hio::maybe_yield;

use super::{
  DdlExecutor, HnswBuildTarget, family::FamilyBuild,
  index_build::{BackfillRun, HnswUsageLog},
  safepoint::BackfillBarrier,
};
use crate::{
  error::{Error, Result},
  job::{DdlJob, JobCheckpoint, TableLease},
};

/// Cache capacity of one online HNSW build.
const HNSW_BUILD_CACHE_CAP: usize = 4_096;
/// Adjacency nodes merged by one bounded `flush_delta` round.
const HNSW_FLUSH_BATCH: usize = 256;
/// Conditional-update attempts of one HNSW backfill page.
const HNSW_PAGE_RETRY_MAX: u32 = 16;

/// Backfill batch inputs plus the collector for committed graph byte deltas.
pub(super) struct HnswBackfillRun<'a, P: GcPd> {
  pub(super) run: BackfillRun<'a, P>,
  pub(super) usage_log: Option<&'a HnswUsageLog>,
}

impl<B: KvClient + Clone> DdlExecutor<B> {
  /// Backfills one HNSW index from the table snapshot.
  ///
  /// The build writes vector, adjacency and queue rows under the index prefix
  /// and finally merges every queued node into the persisted graph, so the
  /// index is searchable as soon as a builder becomes `Public`.
  pub(super) async fn backfill_hnsw<P: GcPd>(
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
      pd,
    } = run;
    // Every page reads the same snapshot timestamp; the optional barrier pins
    // history there until the build finishes.
    let read_ts = self.backend().tso().await?;
    let col_id = hnsw_key_column(meta, index)?;
    let phys_table_id = target.map_or(meta.phys_table_id, |target| target.phys_table_id);
    let spec = KvHnsw {
      phys_table_id,
      index_id: index.index_id,
    };
    let mut vector_index = KvHnswIndex::new(
      self.backend().clone(),
      spec,
      hnsw_metric(index),
      HNSW_BUILD_CACHE_CAP,
    )?;
    let mut barrier = match pd {
      Some(pd) => {
        let nonce = self.next_task_id(read_ts, budget).await?;
        Some(BackfillBarrier::arm(pd, self.backend().keyspace(), read_ts, nonce).await?)
      }
      None => None,
    };
    let result = async {
      let checkpoint = job.checkpoint()?;
      let start_cursor = checkpoint.cursor;
      let mut applied_n = checkpoint.applied_n;
      let span = store.row_range().to_kv_bounds();
      let mut scanned = 0_usize;
      let mut cadence = super::CheckpointCadence::new();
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
          if let Some(kind) = budget.expired_kind(Instant::now()) {
            return Err(Error::Timeout(kind));
          }
          let used = effective;
          let pair_li = self
            .backend()
            .scan(ScanReq {
              begin: cursor.clone(),
              end: task_end.clone(),
              limit: used,
              ts: read_ts,
              mode: ReadMode::Leader,
              busy_threshold_ms: super::BACKFILL_BUSY_THRESHOLD_MS,
              not_fill_cache: true,
              request_source: crate::INTERNAL_DDL_SOURCE,
              budget,
              now: Instant::now(),
            })
            .await?;
          if pair_li.is_empty() {
            break;
          }
          // Graph nodes are written outside the executor transaction, so prove
          // the lease before every page and again before merging the delta.
          lease.renew(budget).await?;
          if let Some(barrier) = barrier.as_mut() {
            barrier.renew_if_due().await?;
          }
          let keyspace_id = self.backend().keyspace().id();
          let mut row_li = Vec::with_capacity(pair_li.len());
          for (key, raw) in &pair_li {
            // A NULL vector has no graph node, but it still advances the scan
            // cursor exactly like any other row.
            let aad = RowKeyAad::new(keyspace_id, key);
            let vector = match store
              .decode_projected(raw, &[col_id], aad)?
              .into_iter()
              .next()
            {
              Some(OwnedDatum::Vector(vector)) => vector,
              Some(OwnedDatum::Null) => continue,
              _ => return Err(Error::InvalidTable("hnsw key column is not a vector")),
            };
            let handle = store.decode_row_handle(key)?;
            row_li.push((handle, vector));
          }
          let mut attempt = 0_u32;
          loop {
            let start_ts = self.backend().tso().await?;
            // Re-read the main rows at the graph write snapshot and fence the
            // same transaction with same-value main-row writes. A concurrent
            // DML commit then conflicts with the graph write instead of being
            // overwritten by a stale backfill vector or resurrecting a delete.
            let current_li = self
              .current_hnsw_row_li(store, col_id, &row_li, start_ts, budget)
              .await?;
            let mut node_li = Vec::with_capacity(current_li.len());
            for (handle, vector, _) in &current_li {
              // The bind writes the persisted mapping pair, so the graph node
              // is reachable through the same authoritative handle the DML
              // write path binds.
              let node = vector_index.bind_node_at(handle, start_ts, budget).await?;
              node_li.push((node, vector.as_slice()));
            }
            let write_li: Vec<NodeWrite<'_>> = node_li
              .iter()
              .map(|(node, vector)| NodeWrite {
                node: *node,
                vector,
                neighbor_li: &[],
              })
              .collect();
            let mut extra_li = Vec::with_capacity(current_li.len());
            for (handle, _, raw) in &current_li {
              let row_key = store.row_key(handle);
              extra_li.push(MutationEntry::put(&row_key, raw));
            }
            match vector_index
              .put_and_enqueue_batch_at(&write_li, extra_li, start_ts, budget)
              .await
            {
              Ok(()) => break,
              Err(err) if is_hnsw_conflict(&err) && attempt + 1 < HNSW_PAGE_RETRY_MAX => {
                cas_backoff_wait(attempt, budget).await?;
                attempt = attempt.saturating_add(1);
              }
              Err(err) => return Err(err.into()),
            }
          }
          scanned = scanned.saturating_add(pair_li.len());
          applied_n = applied_n.saturating_add(pair_li.len() as u64);
          effective = used.saturating_mul(2).min(batch);
          let Some((last, _)) = pair_li.last() else {
            break;
          };
          let next_cursor = anydb_base::next_key(last);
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
        if let Some(kind) = budget.expired_kind(Instant::now()) {
          return Err(Error::Timeout(kind));
        }
        lease.renew(budget).await?;
        if let Some(barrier) = barrier.as_mut() {
          barrier.renew_if_due().await?;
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
  ///
  /// The current rows are read at a fresh snapshot before the graph write, so
  /// a concurrent update or delete observed there is removed from the batch.
  async fn current_hnsw_row_li(
    &self,
    store: &TableStore,
    col_id: ColId,
    row_li: &[(Handle, Vec<f32>)],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Handle, Vec<f32>, Vec<u8>)>> {
    if row_li.is_empty() {
      return Ok(Vec::new());
    }
    let keyspace_id = self.backend().keyspace().id();
    let key_li: Vec<Vec<u8>> = row_li
      .iter()
      .map(|(handle, _)| store.row_key(handle))
      .collect();
    let raw_li = self
      .backend()
      .get(GetReq {
        key_li: key_li.clone(),
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let mut keep_li = Vec::with_capacity(row_li.len());
    for (((handle, vector), key), raw) in row_li.iter().zip(&key_li).zip(raw_li) {
      let Some(raw) = raw else {
        continue;
      };
      let value_li = store.decode_projected(&raw, &[col_id], RowKeyAad::new(keyspace_id, key))?;
      if let Some(OwnedDatum::Vector(current)) = value_li.into_iter().next()
        && current.as_slice() == vector.as_slice()
      {
        keep_li.push((handle.clone(), vector.clone(), raw));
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
