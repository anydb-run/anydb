//! Online GIN index backfill delegated to a text-search host.

use anydb_catalog::{IndexMeta, TableMeta};
use anydb_spi_kv::{KeyRange, KvStore};
use hio_exec::maybe_yield;
use ordkey::next_key;

use super::{
  DdlExecutor, GinBackfillHost, GinPage, GinRow,
  backfill_driver::{BackfillDriver, RangePager},
  family::FamilyBuild,
  index::cleanup_budget,
  index_build::BackfillRun,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::{DdlJob, JobCheckpoint, TableLease},
};

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Backfills one GIN index through `gin`.
  ///
  /// Every page is handed to the host in table order; the executor only owns
  /// paging, deadlines and the durable cursor, so it never writes a guessed
  /// key layout of its own.
  pub(super) async fn backfill_gin<G: GinBackfillHost, P: SafePointPlane>(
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
      safe_point,
    } = run;
    // Every page reads the same snapshot timestamp; the optional barrier pins
    // history there until the build finishes.
    let (read_hlc, read_ts) = BackfillDriver::probe_snapshot(self, budget).await?;
    let mut driver = BackfillDriver::arm(self, safe_point, read_ts, budget, abort).await?;
    let mut dirty = false;
    let result = async {
      let checkpoint = job.checkpoint()?;
      let start_cursor = checkpoint.cursor;
      let mut applied_n = checkpoint.applied_n;
      let span = store.row_range().to_kv_bounds();
      let mut scanned = 0_usize;
      let mut cadence = super::CheckpointCadence::new();
      let task_li = driver.plan_tasks(&span, &start_cursor);
      let mut pager = RangePager::new(task_li, batch);
      while let Some((cursor, task_end, used)) = pager.next_window() {
        driver.check_liveness()?;
        let deadline = budget.effective_deadline_checked()?;
        let pair_li = self
          .backend()
          .scan(
            &KeyRange::forward(cursor.to_vec(), task_end.to_vec(), used as usize),
            Some(read_hlc),
            deadline,
          )
          .await?;
        driver.check_liveness()?;
        if pair_li.is_empty() {
          pager.finish_range();
          continue;
        }
        // The host writes index rows outside this executor's transaction, so
        // the lease must be proven live before every page, including a page
        // that ends the build.
        lease.renew(budget).await?;
        driver.renew_barrier().await?;
        let page_len = pair_li.len();
        let Some(last_key) = pair_li.last().map(|pair| pair.key.clone()) else {
          pager.finish_range();
          continue;
        };
        let key_ref_li: Vec<&[u8]> = pair_li.iter().map(|pair| pair.key.as_slice()).collect();
        let live_li = self
          .backend()
          .batch_get(&key_ref_li, None, deadline)
          .await?;
        let row_li: Vec<GinRow> = pair_li
          .into_iter()
          .zip(live_li)
          .filter_map(|(pair, live)| {
            if live.as_deref() == Some(pair.val.as_slice()) {
              Some((pair.key, pair.val))
            } else {
              None
            }
          })
          .collect();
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
        let next_cursor = next_key(&last_key);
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
        pager.complete_fixed_page(page_len, next_cursor);
        maybe_yield().await;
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
      && let Err(err) = self.queue.checkpoint(job, lease, cleanup_budget()).await
    {
      log::warn!("GIN backfill checkpoint of committed pages failed: {err}");
    }
    driver.finish(result).await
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
