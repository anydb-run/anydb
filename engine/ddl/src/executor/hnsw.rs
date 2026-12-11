//! Online HNSW vector-index backfill.

use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, SqlType, TimeoutKind};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_index::{KvHnsw, KvHnswIndex, VectorMetric, hnsw_node_id};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use hio::maybe_yield;

use super::{
  DdlExecutor, HnswBuildTarget, family::FamilyBuild, index_build::BackfillRun, successor,
};
use crate::{
  error::{Error, Result},
  gc::range_pair,
  job::{DdlJob, JobCheckpoint, ShardLease},
};

/// Cache capacity of one online HNSW build.
const HNSW_BUILD_CACHE_CAP: usize = 4_096;

impl<B: KvClient + Clone> DdlExecutor<B> {
  /// Backfills one HNSW index from the table snapshot.
  ///
  /// The build writes vector, adjacency and queue rows under the index prefix
  /// and finally merges every queued node into the persisted graph, so the
  /// index is searchable as soon as a builder becomes `Public`.
  pub(super) async fn backfill_hnsw(
    &self,
    build: FamilyBuild<'_>,
    target: Option<HnswBuildTarget>,
    job: &mut DdlJob,
    lease: &ShardLease<'_, B>,
    run: BackfillRun<'_>,
  ) -> Result<usize> {
    let FamilyBuild { meta, index, store } = build;
    let BackfillRun {
      batch,
      budget,
      abort,
    } = run;
    let col_id = hnsw_key_column(meta, index)?;
    let (phys_table_id, scope_id) = target.map_or((meta.phys_table_id, meta.scope_id), |target| {
      (target.phys_table_id, target.scope_id)
    });
    let spec = KvHnsw {
      phys_table_id,
      index_id: index.index_id,
      scope_id,
    };
    let mut vector_index = KvHnswIndex::new(
      self.backend().clone(),
      spec,
      hnsw_metric(index),
      HNSW_BUILD_CACHE_CAP,
    )?;
    let checkpoint = job.checkpoint()?;
    let start_cursor = checkpoint.cursor;
    let mut applied_n = checkpoint.applied_n;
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
        // Graph nodes are written outside the executor transaction, so prove
        // the lease before every page and again before merging the delta.
        lease.renew(budget).await?;
        for (key, raw) in &pair_li {
          // A NULL vector has no graph node, but it still advances the scan
          // cursor exactly like any other row.
          let vector = match store.decode_projected(raw, &[col_id])?.into_iter().next() {
            Some(OwnedDatum::Vector(vector)) => vector,
            Some(OwnedDatum::Null) => continue,
            _ => return Err(Error::InvalidTable("hnsw key column is not a vector")),
          };
          let handle = store.decode_row_handle(key)?;
          let node = hnsw_node_id(&handle);
          // The node id is identical to the one DML maintenance derives from
          // the same stored handle, so updates and deletes hit this graph row.
          vector_index.put_node(node, &vector, &[], budget).await?;
          vector_index.enqueue(node, budget).await?;
        }
        scanned = scanned.saturating_add(pair_li.len());
        applied_n = applied_n.saturating_add(pair_li.len() as u64);
        effective = used.saturating_mul(2).min(batch);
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
    loop {
      lease.renew(budget).await?;
      if vector_index.flush_delta(usize::MAX, budget).await? == 0 {
        break;
      }
    }
    Ok(scanned)
  }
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
