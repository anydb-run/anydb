//! Volatile-default column backfill and region-aligned scan splitting.

use core::future::{Future, ready};
use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget, TimeoutKind};
use anydb_kv::{GcPd, GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{RowKeyAad, TableStore, encode_row_xmin};
use hio::maybe_yield;

use super::{
  BACKFILL_BUSY_THRESHOLD_MS, BackfillJob, BackfillRange, DdlCall, DdlExecutor,
  is_retryable_write,
  safepoint::{BackfillBarrier, NoPd},
};
use crate::{
  error::{Error, Result},
  job::{DdlJob, active_key, commit_mutation_li_at},
};

/// Reused descriptor version, store and projection of one backfill.
type BackfillCache = (u64, TableStore, Vec<ColId>);

impl<B: KvClient> DdlExecutor<B> {
  /// Rewrites one column of every existing row in bounded batches.
  ///
  /// Each batch reloads the current descriptor, so a column added by a
  /// concurrent `ADD COLUMN` is decoded and preserved instead of being erased
  /// by a stale projection. A row that already carries the new column (written
  /// by a concurrent DML after the metadata commit) is skipped. If evaluating
  /// any row in a page fails, that page is aborted before any write is sent
  /// and progress is not advanced.
  pub async fn run_backfill<F>(
    &self,
    job: &BackfillJob,
    batch: u32,
    call: DdlCall<'_>,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize) -> Result<OwnedDatum>,
  {
    self
      .run_backfill_inner::<_, _, NoPd>(None, job, batch, call, |idx, _row| {
        ready(next_value(idx))
      })
      .await
  }

  /// Rewrites one column with an async evaluator that receives each missing
  /// row's existing columns.
  ///
  /// Rows that already carry the target column are skipped without invoking
  /// `next_value`. Any evaluation or coercion error aborts the current page
  /// before committing and leaves progress unchanged.
  pub async fn run_backfill_async<F, Fut>(
    &self,
    job: &BackfillJob,
    batch: u32,
    call: DdlCall<'_>,
    next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize, &[(ColId, OwnedDatum)]) -> Fut,
    Fut: Future<Output = Result<OwnedDatum>>,
  {
    self
      .run_backfill_inner::<F, Fut, NoPd>(None, job, batch, call, next_value)
      .await
  }

  /// Rewrites one column while pinning the GC safe point at the start stamp.
  ///
  /// The barrier is armed before the first batch and released on both the
  /// success and the failure path, so a cancellation cannot leave history
  /// pinned or collected below a running backfill.
  pub async fn run_backfill_pd<F, P: GcPd>(
    &self,
    pd: &P,
    job: &BackfillJob,
    batch: u32,
    call: DdlCall<'_>,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize) -> Result<OwnedDatum>,
  {
    self
      .run_backfill_inner(Some(pd), job, batch, call, |idx, _row| {
        ready(next_value(idx))
      })
      .await
  }

  /// Runs one column backfill with an optional safe-point barrier.
  async fn run_backfill_inner<F, Fut, P: GcPd>(
    &self,
    pd: Option<&P>,
    job: &BackfillJob,
    batch: u32,
    call: DdlCall<'_>,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize, &[(ColId, OwnedDatum)]) -> Fut,
    Fut: Future<Output = Result<OwnedDatum>>,
  {
    let DdlCall { budget, abort } = call;
    if batch == 0 {
      return Err(Error::InvalidTable("backfill batch must be non-zero"));
    }
    let mut barrier = match pd {
      Some(pd) => {
        let start_ts = self.backend().tso().await?;
        let nonce = self.next_task_id(start_ts, budget).await?;
        Some(BackfillBarrier::arm(pd, self.backend().keyspace(), start_ts, nonce).await?)
      }
      None => None,
    };
    let result = async {
      let store = TableStore::new(job.table.clone(), job.handle_col)?;
      let span = store.row_range().to_kv_bounds();
      // Reuse one TableStore until the descriptor version changes. Rebuilding it
      // per page recompiles every index specification for no benefit, while the
      // version check still picks up a concurrently added column. The initial
      // store already carries the requested projection, so the first page does
      // not rebuild it.
      let projection = store
        .full_projection()
        .into_iter()
        .filter(|column| *column != job.column.col_id)
        .collect();
      let mut cached: Option<BackfillCache> = Some((job.table.table_version, store, projection));
      let mut progress_job = match job.job_id {
        Some(job_id) => {
          self
            .load_add_column_job_point(job.table.org_id.get(), job_id, budget)
            .await?
        }
        None => None,
      };
      let resume_cursor = if let Some(ref pjob) = progress_job {
        pjob.add_column_spec()?.cursor
      } else {
        job.cursor.clone()
      };
      let mut scanned = if let Some(ref pjob) = progress_job {
        usize::try_from(pjob.add_column_spec()?.applied_n).unwrap_or(0)
      } else {
        usize::try_from(job.applied_n).unwrap_or(0)
      };
      for (task_begin, task_end) in self.backfill_task_li(&span) {
        if !resume_cursor.is_empty() && !task_end.is_empty() && task_end <= resume_cursor {
          continue;
        }
        let mut cursor = if !resume_cursor.is_empty() && resume_cursor > task_begin {
          resume_cursor.clone()
        } else {
          task_begin
        };
        let mut effective = batch;
        let mut unit_retry = 0_u8;
        loop {
          if abort.is_aborted() {
            return Err(Error::Timeout(TimeoutKind::Statement));
          }
          if let Some(kind) = budget.expired_kind(Instant::now()) {
            return Err(Error::Timeout(kind));
          }
          if let Some(barrier) = barrier.as_mut() {
            barrier.renew_if_due().await?;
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
          let (latest, _) = self
            .read_table(
              (
                job.table.org_id.get(),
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
          if cached
            .as_ref()
            .is_none_or(|(version, ..)| *version != latest.table_version)
          {
            let store = TableStore::new(latest.clone(), job.handle_col)?;
            let projection = store
              .full_projection()
              .into_iter()
              .filter(|column| *column != job.column.col_id)
              .collect();
            cached = Some((latest.table_version, store, projection));
          }
          let Some((_, latest_store, projection)) = cached.as_ref() else {
            return Err(Error::InvalidTable("backfill projection is unavailable"));
          };
          let base = scanned;
          let keyspace_id = self.backend().keyspace().id();
          let mut mutation_li = Vec::with_capacity(pair_li.len());
          for (offset, (key, raw)) in pair_li.iter().enumerate() {
            let aad = RowKeyAad::new(keyspace_id, key);
            let prepared = latest_store.prepare_row(raw, aad)?;
            if prepared.has_col(job.column.col_id)? {
              continue;
            }
            let mut value_li = prepared.decode_row_li(projection)?;
            let val = next_value(base.saturating_add(offset), &value_li).await?;
            let position =
              value_li.partition_point(|(col_id, _)| col_id.get() < job.column.col_id.get());
            value_li.insert(position, (job.column.col_id, val));
            // Keep the writing transaction id of the original row; rewriting only
            // one column must not make every row look freshly inserted to MVCC.
            let new_raw = encode_row_xmin(&value_li, prepared.xmin(), aad)?;
            mutation_li.push(MutationEntry::put(key, &new_raw));
          }
          if mutation_li.is_empty() {
            scanned = scanned.saturating_add(pair_li.len());
            effective = used.saturating_mul(2).min(batch);
            unit_retry = 0;
          } else {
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
          }
          if pair_li.len() < used as usize {
            break;
          }
          let Some((last, _)) = pair_li.last() else {
            break;
          };
          cursor = anydb_base::next_key(last);
          if let Some(pjob) = progress_job.as_mut() {
            let mut spec = pjob.add_column_spec()?;
            spec.cursor = cursor.clone();
            spec.applied_n = scanned as u64;
            pjob.set_add_column_spec(&spec)?;
            self.save_add_column_job_point(pjob, budget).await?;
          }
          if !task_end.is_empty() && cursor >= task_end {
            break;
          }
          maybe_yield().await;
        }
      }
      Ok(scanned)
    }
    .await;
    let released = match barrier {
      Some(barrier) => barrier.release().await,
      None => Ok(()),
    };
    match (result, released) {
      (Ok(scanned), Ok(())) => Ok(scanned),
      (Ok(_), Err(err)) => Err(err),
      (Err(err), _) => Err(err),
    }
  }

  /// Splits a logical span along the local region cache.
  ///
  /// Every returned sub-range tiles `[begin, end)` exactly. A gap between two
  /// routed regions is filled with the missing local segment only, so a stale
  /// cache never re-scans the whole span; an unusable boundary falls back to
  /// the whole span, which is still correct.
  pub(crate) fn backfill_task_li(&self, span: &BackfillRange) -> Vec<BackfillRange> {
    self.backfill_task_li_on(self.backend(), span)
  }

  /// Splits a logical span along the region cache of an explicit backend.
  pub(crate) fn backfill_task_li_on(
    &self,
    backend: &B,
    span: &BackfillRange,
  ) -> Vec<BackfillRange> {
    let (begin, end) = (span.0.as_slice(), span.1.as_slice());
    let full = || vec![(begin.to_vec(), end.to_vec())];
    let codec = backend.keyspace();
    let physical = codec.pack_range(begin, end);
    let route_li = backend.route(&physical.start, &physical.end);
    if route_li.is_empty() {
      return full();
    }
    let mut out = Vec::with_capacity(route_li.len());
    let mut cursor = begin.to_vec();
    for route in route_li {
      let Ok(raw_start) = codec.strip_key(&route.start) else {
        return full();
      };
      let raw_end = if route.end.is_empty() || route.end.as_slice() >= codec.end_key() {
        end.to_vec()
      } else {
        match codec.strip_key(&route.end) {
          Ok(raw) if !raw.is_empty() => raw.to_vec(),
          _ => return full(),
        }
      };
      // Fill the gap before this region locally instead of abandoning the
      // whole split.
      if raw_start > cursor.as_slice() {
        let gap_end = raw_start.min(end);
        if cursor.as_slice() < gap_end {
          out.push((cursor.clone(), gap_end.to_vec()));
        }
        cursor = gap_end.to_vec();
      }
      let local_end = raw_end.as_slice().min(end);
      if local_end > cursor.as_slice() {
        out.push((cursor.clone(), local_end.to_vec()));
        cursor = local_end.to_vec();
      }
    }
    if cursor.as_slice() < end {
      out.push((cursor, end.to_vec()));
    }
    if out.is_empty() {
      return full();
    }
    let mut expected = begin.to_vec();
    for (start, range_end) in &out {
      if start.as_slice() != expected.as_slice() || start >= range_end {
        return full();
      }
      expected = range_end.clone();
    }
    if expected.as_slice() != end {
      return full();
    }
    out
  }

  /// Reads one active `ADD COLUMN` job by exact primary key (zero scans).
  async fn load_add_column_job_point(
    &self,
    org_id: u64,
    job_id: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<DdlJob>> {
    let shard = self.queue.shard_of(org_id);
    let key = active_key(shard, job_id, org_id);
    let ts = self.backend().tso().await?;
    let raw = self
      .backend()
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter()
      .next()
      .flatten();
    match raw {
      Some(bytes) => Ok(Some(DdlJob::decode(&bytes)?)),
      None => Ok(None),
    }
  }

  /// Persists updated backfill cursor/progress for an active `ADD COLUMN` job.
  async fn save_add_column_job_point(
    &self,
    job: &DdlJob,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let shard = self.queue.shard_of(job.org_id);
    let key = active_key(shard, job.job_id, job.org_id);
    let ts = self.backend().tso().await?;
    let mutation = MutationEntry::put(&key, &job.encode()?).with_assertion(Assertion::Exist);
    commit_mutation_li_at(self.backend(), vec![mutation], ts, budget).await?;
    Ok(())
  }
}
