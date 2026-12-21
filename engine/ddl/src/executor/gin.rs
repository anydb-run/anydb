//! Online GIN index backfill delegated to a text-search host.

use std::time::Instant;

use anydb_base::TimeoutKind;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_kv::{GcPd, KvClient, ReadMode, ScanReq};
use hio::maybe_yield;

use super::{
  DdlExecutor, GinBackfillHost, GinPage, family::FamilyBuild, index_build::BackfillRun,
  safepoint::BackfillBarrier,
};
use crate::{
  error::{Error, Result},
  job::{DdlJob, JobCheckpoint, TableLease},
};

impl<B: KvClient> DdlExecutor<B> {
  /// Backfills one GIN index through `gin`.
  ///
  /// Every page is handed to the host in table order; the executor only owns
  /// paging, deadlines and the durable cursor, so it never writes a guessed
  /// key layout of its own.
  pub(super) async fn backfill_gin<G: GinBackfillHost, P: GcPd>(
    &self,
    build: FamilyBuild<'_>,
    job: &mut DdlJob,
    lease: &TableLease<'_, B>,
    run: BackfillRun<'_, P>,
    gin: &mut G,
  ) -> Result<usize> {
    let FamilyBuild { meta, index, store } = build;
    validate_gin_index(meta, index)?;
    gin.validate()?;
    let BackfillRun {
      batch,
      budget,
      abort,
      pd,
    } = run;
    // Every page reads the same snapshot timestamp; the optional barrier pins
    // history there until the build finishes.
    let read_ts = self.backend().tso().await?;
    let mut barrier = match pd {
      Some(pd) => {
        let nonce = self.next_task_id(read_ts, budget).await?;
        Some(BackfillBarrier::arm(pd, self.backend().keyspace(), read_ts, nonce).await?)
      }
      None => None,
    };
    let mut dirty = false;
    let result = async {
      let checkpoint = job.checkpoint()?;
      let start_cursor = checkpoint.cursor;
      let mut applied_n = checkpoint.applied_n;
      let span = store.row_range().to_kv_bounds();
      let mut scanned = 0_usize;
      let mut cadence = super::CheckpointCadence::new();
      for (task_begin, task_end) in self.backfill_task_li(&span) {
        let mut cursor = if start_cursor.is_empty() {
          task_begin
        } else {
          start_cursor.clone().max(task_begin)
        };
        if !task_end.is_empty() && cursor >= task_end {
          continue;
        }
        loop {
          if abort.is_aborted() {
            return Err(Error::Timeout(TimeoutKind::Statement));
          }
          if let Some(kind) = budget.expired_kind(Instant::now()) {
            return Err(Error::Timeout(kind));
          }
          let pair_li = self
            .backend()
            .scan(ScanReq {
              begin: cursor.clone(),
              end: task_end.clone(),
              limit: batch,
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
          // The host writes index rows outside this executor's transaction, so
          // the lease must be proven live before every page, including a page
          // that ends the build.
          lease.renew(budget).await?;
          if let Some(barrier) = barrier.as_mut() {
            barrier.renew_if_due().await?;
          }
          let page_len = pair_li.len();
          let Some(last_key) = pair_li.last().map(|(key, _)| key.clone()) else {
            break;
          };
          // The host validates each row against its own write transaction so
          // the main-row check and posting write share one conflict boundary.
          let row_li = pair_li;
          let applied = gin
            .apply_page(
              GinPage {
                meta,
                index,
                store,
                row_li: &row_li,
              },
              budget,
              abort,
            )
            .await?;
          if applied != row_li.len() {
            return Err(Error::Host("GIN host applied the wrong row count"));
          }
          // The cursor is advanced only after the host made this page durable,
          // so a restart resumes from committed data and never skips a page.
          gin.commit_page(budget).await?;
          scanned = scanned.saturating_add(page_len);
          applied_n = applied_n.saturating_add(page_len as u64);
          let next_cursor = anydb_base::next_key(&last_key);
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
          if page_len < batch as usize {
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
      Ok(scanned)
    }
    .await;
    // A failed or cancelled build still owns the pages it already committed;
    // persist that progress with a fresh budget so a resuming worker does not
    // repeat them from an older cursor.
    if result.is_err()
      && dirty
      && let Err(err) = self
        .queue
        .checkpoint(job, lease, super::index::cleanup_budget())
        .await
    {
      log::warn!("GIN backfill checkpoint of committed pages failed: {err}");
    }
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

}

/// Ensures one GIN request carries a usable key definition.
pub(super) fn validate_gin_index(meta: &TableMeta, index: &IndexMeta) -> Result<()> {
  if index.key_col_li.is_empty() && index.expr_raw.is_none() {
    return Err(Error::Unsupported("GIN index requires a key column"));
  }
  if index
    .key_col_li
    .iter()
    .any(|column| meta.column(*column).is_none())
  {
    return Err(Error::InvalidTable("index column is not part of the table"));
  }
  Ok(())
}
