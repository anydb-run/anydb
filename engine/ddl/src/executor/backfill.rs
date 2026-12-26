//! Volatile-default column backfill and scan range preparation.

use core::future::{Future, ready};
use std::time::Instant;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget, TimeoutKind, hlc_to_tso_u64};
use anydb_catalog::CatalogMutation;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_store::{TableStore, encode_row_xmin};
use anydb_tuple::RowKeyAad;
use hio::maybe_yield;
use ordkey::next_key;

use super::{
  BackfillJob, BackfillRange, DdlCall, DdlExecutor, is_retryable_write,
  safepoint::KvBackfillBarrier,
};
use crate::{
  error::{Error, Result, commit_ddl_txn_mutations},
  gc::{NoSafePoint, SafePointPlane},
  job::{DdlJob, active_key},
};

/// Reused descriptor version, store and projection of one backfill.
type BackfillCache = (u64, TableStore, Vec<ColId>);

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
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
      .run_backfill_inner::<_, _, NoSafePoint>(None, job, batch, call, |idx, _row| {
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
      .run_backfill_inner::<F, Fut, NoSafePoint>(None, job, batch, call, next_value)
      .await
  }

  /// Rewrites one column while pinning the GC safe point at the start stamp.
  ///
  /// The barrier is armed before the first batch and released on both the
  /// success and the failure path, so a cancellation cannot leave history
  /// pinned or collected below a running backfill.
  pub async fn run_backfill_safe_point<F, P: SafePointPlane>(
    &self,
    safe_point: &P,
    job: &BackfillJob,
    batch: u32,
    call: DdlCall<'_>,
    mut next_value: F,
  ) -> Result<usize>
  where
    F: FnMut(usize) -> Result<OwnedDatum>,
  {
    self
      .run_backfill_inner(Some(safe_point), job, batch, call, |idx, _row| {
        ready(next_value(idx))
      })
      .await
  }

  /// Runs one column backfill with an optional safe-point barrier.
  async fn run_backfill_inner<F, Fut, P: SafePointPlane>(
    &self,
    safe_point: Option<&P>,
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
    let mut barrier = match safe_point {
      Some(safe_point) => {
        let deadline = budget.effective_deadline_checked()?;
        let probe = self.backend().begin(deadline).await?;
        let start_ts = hlc_to_tso_u64(probe.start_ts());
        let _ = probe.rollback().await;
        let start_ts = start_ts?;
        let nonce = self.next_task_id(start_ts, budget).await?;
        Some(
          KvBackfillBarrier::arm(
            self.backend(),
            safe_point,
            self.keyspace(),
            (start_ts, nonce),
            budget,
          )
          .await?,
        )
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
            barrier.renew_if_due(budget).await?;
          }
          let deadline = budget.effective_deadline_checked()?;
          let txn = self.backend().begin(deadline).await?;
          let used = effective;
          let pair_li = match txn
            .scan(
              &KeyRange::forward(cursor.clone(), task_end.clone(), used as usize),
              deadline,
            )
            .await
          {
            Ok(li) => li,
            Err(err) => {
              let _ = txn.rollback().await;
              return Err(err.into());
            }
          };
          if pair_li.is_empty() {
            let _ = txn.rollback().await;
            break;
          }
          let latest = match self
            .read_table_in_txn(
              &txn,
              (
                job.table.org_id.get(),
                job.table.db_id.get(),
                job.table.schema_id.get(),
                job.table.table_id.get(),
              ),
              budget,
            )
            .await
          {
            Ok(Some((latest, _))) => latest,
            Ok(None) => {
              let _ = txn.rollback().await;
              return Err(Error::TableNotFound(job.table.table_id.get()));
            }
            Err(err) => {
              let _ = txn.rollback().await;
              return Err(err);
            }
          };
          if latest.column(job.column.col_id).is_none() {
            let _ = txn.rollback().await;
            return Err(Error::InvalidTable(
              "the column disappeared during backfill",
            ));
          }
          if cached
            .as_ref()
            .is_none_or(|(version, ..)| *version != latest.table_version)
          {
            let store = match TableStore::new(latest.clone(), job.handle_col) {
              Ok(s) => s,
              Err(err) => {
                let _ = txn.rollback().await;
                return Err(err.into());
              }
            };
            let projection = store
              .full_projection()
              .into_iter()
              .filter(|column| *column != job.column.col_id)
              .collect();
            cached = Some((latest.table_version, store, projection));
          }
          let Some((_, latest_store, projection)) = cached.as_ref() else {
            let _ = txn.rollback().await;
            return Err(Error::InvalidTable("backfill projection is unavailable"));
          };
          let base = scanned;
          let keyspace_id = self.keyspace().id();
          let mut mutation_li = Vec::with_capacity(pair_li.len());
          let prep: Result<()> = async {
            for (offset, pair) in pair_li.iter().enumerate() {
              let aad = RowKeyAad::new(keyspace_id, &pair.key);
              let prepared = latest_store.prepare_row(&pair.val, aad)?;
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
              mutation_li.push(CatalogMutation::put(&pair.key, &new_raw));
            }
            Ok(())
          }
          .await;
          if let Err(err) = prep {
            let _ = txn.rollback().await;
            return Err(err);
          }
          if mutation_li.is_empty() {
            let _ = txn.rollback().await;
            scanned = scanned.saturating_add(pair_li.len());
            effective = used.saturating_mul(2).min(batch);
            unit_retry = 0;
          } else {
            match commit_ddl_txn_mutations(self.backend(), txn, mutation_li, budget).await {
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
          let Some(last) = pair_li.last() else {
            break;
          };
          cursor = next_key(&last.key);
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

  /// Prepares the logical scan ranges covering `span`.
  pub(crate) fn backfill_task_li(&self, span: &BackfillRange) -> Vec<BackfillRange> {
    vec![(span.0.clone(), span.1.clone())]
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
    let deadline = budget.effective_deadline_checked()?;
    let raw = self.backend().get(&key, None, deadline).await?;
    match raw {
      Some(bytes) => Ok(Some(DdlJob::decode(&bytes)?)),
      None => Ok(None),
    }
  }

  /// Persists updated backfill cursor/progress for an active `ADD COLUMN` job.
  async fn save_add_column_job_point(&self, job: &DdlJob, budget: TimeoutBudget) -> Result<()> {
    let shard = self.queue.shard_of(job.org_id);
    let key = active_key(shard, job.job_id, job.org_id);
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend().begin(deadline).await?;
    let encoded = match job.encode() {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mutation =
      CatalogMutation::put(&key, &encoded).with_cond(anydb_spi_kv::WriteCond::IfPresent);
    commit_ddl_txn_mutations(self.backend(), txn, vec![mutation], budget).await?;
    Ok(())
  }
}
