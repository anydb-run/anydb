//! Durable index-job recovery for a fresh instance.
//!
//! A statement that dies between its job commit and its terminal archive leaves
//! an active row behind. Recovery pages the active rows of every shard under a
//! byte budget, claims one row at a time, and hands only plain B-tree builds to
//! the existing `resume_index` pipeline. Busy tables, damaged rows and other
//! index families are skipped instead of blocking the rest of the shard.

use anydb_base::TimeoutBudget;
use anydb_catalog::{IndexKind, TableMeta, try_handle_col};
use anydb_spi_kv::KvStore;
use hio_sync::AbortToken;
use ihash::{Entry, HashMap, HashMapExt};

use super::{
  DdlCall, DdlExecutor, IndexBuildReq, NoGinHost,
  index::{ResumeIndexCall, cleanup_budget},
  load_table,
};
use crate::{
  error::{Error, Result},
  gc::SafePointPlane,
  job::{DdlJob, DdlJobState, DdlKind, ShardLease},
};

/// Raw bytes of one active-job page.
const RECOVERY_PAGE_BYTES: usize = 64 * 1024;
/// Jobs one recovery pass starts on one core.
pub const RECOVERY_MAX_JOBS: usize = 4;
/// Backfill batch of a recovered build.
const RECOVERY_BATCH: u32 = 1_024;

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Scans every active job row with a single snapshot and range scan per page,
  /// resuming at most `max_jobs` B-tree index jobs.
  ///
  /// The caller owns the scheduling cadence and the shutdown token. A job whose
  /// table is busy or whose row was claimed elsewhere is skipped, so a busy
  /// table never hides another table behind it.
  pub async fn recover_index_jobs<P: SafePointPlane>(
    &self,
    safe_point: &P,
    budget: TimeoutBudget,
    abort: &AbortToken,
    max_jobs: usize,
  ) -> Result<usize> {
    let mut started = 0usize;
    let max_jobs = max_jobs.max(1);
    let mut lease_map: HashMap<u16, ShardLease<'_, B>> = HashMap::new();
    let mut cursor: Option<Vec<u8>> = None;
    loop {
      if started >= max_jobs || abort.is_aborted() {
        break;
      }
      let page = match self
        .queue
        .active_all_page(cursor.as_deref(), RECOVERY_PAGE_BYTES, budget)
        .await
      {
        Ok(page) => page,
        Err(err) => {
          log::warn!("DDL recovery active scan failed: {err}");
          break;
        }
      };
      for job in &page.job_li {
        if started >= max_jobs || abort.is_aborted() {
          break;
        }
        if !recoverable(job) {
          continue;
        }
        let shard = self.queue.shard_of(job.org_id);
        if let Entry::Vacant(entry) = lease_map.entry(shard) {
          match self.queue.try_lease(shard, budget).await? {
            Some(held) => {
              entry.insert(held);
            }
            None => continue,
          }
        }
        let Some(held) = lease_map.get(&shard) else {
          continue;
        };
        match self.recover_one(job, held, safe_point, abort).await {
          Ok(true) => started = started.saturating_add(1),
          Ok(false) => {}
          Err(Error::LeaseLost) => {}
          Err(err) => {
            log::warn!("DDL recovery for job {} failed: {err}", job.job_id);
          }
        }
      }
      match page.next {
        Some(next) => cursor = Some(next),
        None => break,
      }
    }
    for (shard, lease) in lease_map {
      if let Err(err) = self.queue.release(&lease, cleanup_budget()).await {
        log::warn!("DDL recovery lease release on shard {shard} failed: {err}");
      }
    }
    Ok(started)
  }

  /// Claims and resumes one active job.
  ///
  /// Returns whether this worker actually started the build.
  async fn recover_one<P: SafePointPlane>(
    &self,
    job: &DdlJob,
    lease: &ShardLease<'_, B>,
    safe_point: &P,
    abort: &AbortToken,
  ) -> Result<bool> {
    // Queue paging has a scan deadline, but one resumed job is bounded only by
    // shutdown cancellation, lease renewal and each storage operation's timeout.
    let budget = TimeoutBudget::empty();
    let Some(mut job) = self.queue.claim(job, lease, budget).await? else {
      return Ok(false);
    };
    let Some(meta) = load_table(
      self.backend(),
      job.org_id,
      job.db_id,
      job.schema_id,
      job.table_id,
      budget,
    )
    .await?
    else {
      self.fail_job(&job, lease, budget).await?;
      return Ok(false);
    };
    if meta.org_id.get() != job.org_id
      || meta.db_id.get() != job.db_id
      || meta.schema_id.get() != job.schema_id
      || meta.table_id.get() != job.table_id
    {
      self.fail_job(&job, lease, budget).await?;
      return Ok(false);
    }
    let call = DdlCall { budget, abort };
    if job.kind == DdlKind::AddColumn {
      return self
        .recover_add_column(&meta, &job, call, lease, budget)
        .await;
    }
    match self
      .resume_index_inner::<NoGinHost, P>(
        ResumeIndexCall {
          meta: &meta,
          job: &mut job,
          handle_col: try_handle_col(&meta)?,
          batch: RECOVERY_BATCH,
          preserve_on_abort: true,
        },
        safe_point,
        IndexBuildReq {
          call,
          gin: &mut NoGinHost,
        },
      )
      .await
    {
      Ok(_) => Ok(true),
      Err(Error::LeaseLost) => Ok(false),
      Err(Error::InvalidJob(_)) => {
        // Revoked, rebuilt under the same name, or a definition mismatch: keep
        // the terminal decision in the archive and leave the live descriptor
        // untouched.
        self.fail_job(&job, lease, budget).await?;
        Ok(false)
      }
      Err(err) => Err(err),
    }
  }

  /// Takes over one expired `ADD COLUMN` job.
  ///
  /// Metadata-only phases finish through the normal lifecycle. Row backfills
  /// need a session evaluator that recovery does not own, so an expired
  /// backfill is rolled back to keep the table usable for later DDL.
  async fn recover_add_column(
    &self,
    meta: &TableMeta,
    job: &DdlJob,
    call: DdlCall<'_>,
    lease: &ShardLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    match self.resume_add_column_job(meta, job.job_id, call).await {
      Ok(report) if report.backfill.is_none() => Ok(true),
      Ok(_) => match self.abort_add_column_job(meta, job.job_id, call).await {
        Ok(_) => Ok(true),
        Err(Error::LeaseLost) => Ok(false),
        Err(err) => Err(err),
      },
      Err(Error::LeaseLost) => Ok(false),
      Err(Error::InvalidJob(_)) => match self.abort_add_column_job(meta, job.job_id, call).await {
        Ok(_) | Err(Error::LeaseLost) => Ok(false),
        Err(Error::InvalidJob(_)) => {
          self.fail_job(job, lease, budget).await?;
          Ok(false)
        }
        Err(err) => Err(err),
      },
      Err(err) => Err(err),
    }
  }

  /// Moves one unrecoverable job to the failed archive.
  async fn fail_job(
    &self,
    job: &DdlJob,
    lease: &ShardLease<'_, B>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut terminal = job.clone();
    terminal.state = DdlJobState::Failed;
    self.queue.archive(&terminal, lease, budget).await
  }
}

/// Whether one active row belongs to the recovery path.
fn recoverable(job: &DdlJob) -> bool {
  if job.state.is_terminal() {
    return false;
  }
  match job.kind {
    DdlKind::CreateIndex => match job.checkpoint() {
      Ok(checkpoint) => checkpoint
        .index
        .is_some_and(|index| index.kind == IndexKind::BTree),
      Err(err) => {
        log::warn!("DDL recovery skipped job {}: {err}", job.job_id);
        false
      }
    },
    DdlKind::AddColumn => match job.add_column_spec() {
      Ok(_) => true,
      Err(err) => {
        log::warn!("DDL recovery skipped column job {}: {err}", job.job_id);
        false
      }
    },
    _ => false,
  }
}
