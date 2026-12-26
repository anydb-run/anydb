//! Online GIN index backfill delegated to a text-search host.

use std::time::Instant;

use anydb_base::{TimeoutKind, hlc_to_tso_u64};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use hio::maybe_yield;
use ordkey::next_key;

use super::{
  DdlExecutor, GinBackfillHost, GinPage, GinRow, family::FamilyBuild, index::cleanup_budget,
  index_build::BackfillRun, safepoint::KvBackfillBarrier,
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
    let deadline = budget.effective_deadline_checked()?;
    let probe = self.backend().begin(deadline).await?;
    let read_hlc = probe.start_ts();
    let read_ts = hlc_to_tso_u64(read_hlc);
    let _ = probe.rollback().await;
    let read_ts = read_ts?;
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
          let deadline = budget.effective_deadline_checked()?;
          let pair_li = self
            .backend()
            .scan(
              &KeyRange::forward(cursor.clone(), task_end.clone(), batch as usize),
              Some(read_hlc),
              deadline,
            )
            .await?;
          if abort.is_aborted() {
            return Err(Error::Timeout(TimeoutKind::Statement));
          }
          if pair_li.is_empty() {
            break;
          }
          // The host writes index rows outside this executor's transaction, so
          // the lease must be proven live before every page, including a page
          // that ends the build.
          lease.renew(budget).await?;
          if let Some(barrier) = barrier.as_mut() {
            barrier.renew_if_due(budget).await?;
          }
          let page_len = pair_li.len();
          let Some(last_key) = pair_li.last().map(|pair| pair.key.clone()) else {
            break;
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
      && let Err(err) = self.queue.checkpoint(job, lease, cleanup_budget()).await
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
