//! Online GIN index backfill delegated to a text-search host.

use std::time::Instant;

use anydb_base::TimeoutKind;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use hio::maybe_yield;

use super::{
  DdlExecutor, GinBackfillHost, GinPage, family::FamilyBuild, index_build::BackfillRun, successor,
};
use crate::{
  error::{Error, Result},
  gc::range_pair,
  job::{DdlJob, JobCheckpoint, ShardLease},
};

impl<B: KvClient> DdlExecutor<B> {
  /// Backfills one GIN index through `gin`.
  ///
  /// Every page is handed to the host in table order; the executor only owns
  /// paging, deadlines and the durable cursor, so it never writes a guessed
  /// key layout of its own.
  pub(super) async fn backfill_gin<G: GinBackfillHost>(
    &self,
    build: FamilyBuild<'_>,
    job: &mut DdlJob,
    lease: &ShardLease<'_, B>,
    run: BackfillRun<'_>,
    gin: &mut G,
  ) -> Result<usize> {
    let FamilyBuild { meta, index, store } = build;
    validate_gin_index(meta, index)?;
    gin.validate()?;
    let BackfillRun {
      batch,
      budget,
      abort,
    } = run;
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
        // The host writes index rows outside this executor's transaction, so
        // the lease must be proven live before every page, including a page
        // that ends the build.
        lease.renew(budget).await?;
        let applied = gin
          .apply_page(
            GinPage {
              meta,
              index,
              store,
              row_li: &pair_li,
            },
            budget,
            abort,
          )
          .await?;
        if applied != pair_li.len() {
          return Err(Error::Host("GIN host applied the wrong row count"));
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
    Ok(scanned)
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
