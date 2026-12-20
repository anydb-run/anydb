//! Online GIN index backfill delegated to a text-search host.

use std::time::Instant;

use anydb_base::{ColId, TimeoutBudget, TimeoutKind};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_kv::{GcPd, GetReq, KvClient, ReadMode, ScanReq};
use anydb_store::TableStore;
use hio::maybe_yield;

use super::{
  DdlExecutor, GinBackfillHost, GinPage, GinRow, decode_projected, family::FamilyBuild,
  index_build::BackfillRun, safepoint::BackfillBarrier,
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
          // Drop rows updated or deleted after the snapshot so the host never
          // writes a stale posting over a concurrent DML write.
          let row_li = self
            .current_gin_row_li(index, store, pair_li, budget)
            .await?;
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

  /// Keeps snapshot rows whose current indexed columns still match the snapshot.
  ///
  /// The current rows are read at a fresh snapshot before handing the page to
  /// the host, so a row updated or deleted after the snapshot is never written
  /// with its stale value.
  async fn current_gin_row_li(
    &self,
    index: &IndexMeta,
    store: &TableStore,
    pair_li: Vec<GinRow>,
    budget: TimeoutBudget,
  ) -> Result<Vec<GinRow>> {
    if pair_li.is_empty() {
      return Ok(pair_li);
    }
    let ts = self.backend().tso().await?;
    let key_li: Vec<Vec<u8>> = pair_li.iter().map(|(key, _)| key.clone()).collect();
    let raw_li = self
      .backend()
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?;
    let keyspace_id = self.backend().keyspace().id();
    let projection = gin_compare_projection(index, store);
    let mut keep_li = Vec::with_capacity(pair_li.len());
    for ((key, old_raw), raw) in pair_li.into_iter().zip(raw_li) {
      let Some(current_raw) = raw else {
        continue;
      };
      if current_raw == old_raw {
        keep_li.push((key, old_raw));
        continue;
      }
      let aad = anydb_store::RowKeyAad::new(keyspace_id, &key);
      let old_li = decode_projected(store, &old_raw, &projection, aad)?;
      let current_li = decode_projected(store, &current_raw, &projection, aad)?;
      if old_li == current_li {
        keep_li.push((key, old_raw));
      }
    }
    Ok(keep_li)
  }
}

/// Columns compared to decide whether a snapshot row still matches the table.
fn gin_compare_projection(index: &IndexMeta, store: &TableStore) -> Vec<ColId> {
  if index.expr_raw.is_some() || index.pred_raw.is_some() {
    return store.full_projection();
  }
  let mut projection = index.key_col_li.clone();
  for column in &index.include_col_li {
    if !projection.contains(column) {
      projection.push(*column);
    }
  }
  projection.sort_unstable_by_key(|column| column.get());
  projection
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
