//! Volatile-default column backfill and region-aligned scan splitting.

use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget, TimeoutKind};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_store::{TableStore, encode_row};
use hio::maybe_yield;
use hio_sync::AbortToken;

use super::{
  BackfillJob, BackfillRange, DdlExecutor, decode_projected, is_retryable_write, read_table_at,
  row_has_column, successor,
};
use crate::{
  error::{Error, Result},
  job::commit_mutation_li_at,
};

impl<B: KvClient> DdlExecutor<B> {
  /// Rewrites one column of every existing row in bounded batches.
  ///
  /// Each batch reloads the current descriptor, so a column added by a
  /// concurrent `ADD COLUMN` is decoded and preserved instead of being erased
  /// by a stale projection. A row that already carries the new column (written
  /// by a concurrent DML after the metadata commit) is skipped.
  pub async fn run_backfill<F>(
    &self,
    job: &BackfillJob,
    batch: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize) -> OwnedDatum,
  {
    if batch == 0 {
      return Err(Error::InvalidTable("backfill batch must be non-zero"));
    }
    let store = TableStore::new(job.table.clone(), job.handle_col)?;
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
        let (latest, _) = read_table_at(
          self.backend(),
          (
            job.table.tenant_id.get(),
            job.table.db_id.get(),
            job.table.schema_id.get(),
            job.table.table_id.get(),
          ),
          ts,
          budget,
        )
        .await?
        .ok_or(Error::TableNotFound(job.table.table_id.get()))?;
        if latest.column(job.column.col_id).is_none() {
          return Err(Error::InvalidTable(
            "the column disappeared during backfill",
          ));
        }
        let latest_store = TableStore::new(latest.clone(), job.handle_col)?;
        let projection: Vec<ColId> = latest_store
          .full_projection()
          .into_iter()
          .filter(|column| *column != job.column.col_id)
          .collect();
        let base = scanned;
        let mut mutation_li = Vec::with_capacity(pair_li.len());
        for (offset, (key, raw)) in pair_li.iter().enumerate() {
          if row_has_column(raw, job.column.col_id)? {
            continue;
          }
          let mut value_li = decode_projected(&latest_store, raw, &projection)?;
          let position =
            value_li.partition_point(|(col_id, _)| col_id.get() < job.column.col_id.get());
          value_li.insert(
            position,
            (job.column.col_id, next_value(base.saturating_add(offset))),
          );
          let new_raw = encode_row(&value_li)?;
          mutation_li.push(MutationEntry::put(key, &new_raw));
        }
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

  /// Splits the backfill span along the local region cache.
  ///
  /// The returned sub-ranges must tile `[begin, end)` exactly. Any routing
  /// failure, gap or mismatched boundary falls back to the whole span, so a
  /// backfill can never silently skip a Region.
  pub(crate) fn backfill_task_li(&self, span: &BackfillRange) -> Vec<BackfillRange> {
    let (begin, end) = (span.0.as_slice(), span.1.as_slice());
    let full = || vec![(begin.to_vec(), end.to_vec())];
    let codec = self.backend().keyspace();
    let physical = codec.pack_range(begin, end);
    let route_li = self.backend().route(&physical.start, &physical.end);
    if route_li.is_empty() {
      return full();
    }
    let mut out = Vec::with_capacity(route_li.len());
    let mut expected_start = begin.to_vec();
    for route in route_li {
      let Ok(raw_start) = codec.strip_key(&route.start) else {
        return full();
      };
      if raw_start != expected_start.as_slice() {
        return full();
      }
      let logical_end = if route.end.is_empty() || route.end.as_slice() >= codec.end_key() {
        end.to_vec()
      } else {
        match codec.strip_key(&route.end) {
          Ok(raw) if !raw.is_empty() => raw.to_vec(),
          _ => return full(),
        }
      };
      if raw_start >= logical_end.as_slice() {
        return full();
      }
      out.push((raw_start.to_vec(), logical_end.clone()));
      expected_start = logical_end.clone();
    }
    if expected_start.as_slice() != end {
      return full();
    }
    out
  }
}

/// Keeps the `ColId` re-export used by callers of [`BackfillJob`].
const _: fn(ColId) -> u32 = ColId::get;
