//! Archive ordering and capacity pruning of the DDL job queue.
//!
//! An archived job is keyed by the timestamp of the transaction that moved it
//! out of the active queue, so retention follows queue order instead of each
//! org's local job counter. A key-only index row shares that order and lets
//! pruning find the retention boundary without reading history payloads.

use std::time::Instant;

use anydb_base::{KeyRange, TimeoutBudget};
use anydb_catalog::is_cas_conflict;
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{
  ARCHIVE_TAG, DdlJob, DdlJobState, DdlKind, DdlQueue, JobFence, RECORD_TAG_POS, active_key,
  add_col_ptr_key, commit_mutation_li_at, prefix_range, shard_prefix,
};
use crate::error::{Error, Result};

/// Row marker of the key-only archive time index.
const ARCHIVE_INDEX_TAG: u8 = b'i';
/// Archived jobs one shard retains before the oldest rows are pruned.
const SHARD_ARCHIVE_CAP: usize = 1_024;
/// Archived jobs deleted by one capacity-pruning transaction.
const ARCHIVE_PRUNE_BATCH: usize = 64;
/// Archive index keys read by one pruning page.
const ARCHIVE_PRUNE_PAGE: u32 = 256;
/// Key bytes one pruning call may delete before leaving the rest for later.
const ARCHIVE_PRUNE_BYTE_CNT: usize = 256 * 1024;

/// Key of one archived job row ordered by archive time, org and job.
///
/// The transaction timestamp is the ordering instant: two archives that
/// commit concurrently are ordered by the TSO they observed, with the stable
/// org and job identity breaking a tie. The previous `(job_id, org)`
/// order mixed unrelated orgs' local counters.
pub(crate) fn archive_key(shard: u16, archive_ts: u64, org_id: u64, job_id: u64) -> Vec<u8> {
  let mut out = shard_prefix(ARCHIVE_TAG, shard);
  out.reserve(24);
  out.extend_from_slice(&archive_ts.to_be_bytes());
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&job_id.to_be_bytes());
  out
}

/// Key of one archive-index row ordered by the same tuple as the history.
///
/// The value is empty: pruning only needs keys, so it never loads a full
/// history payload on the response path.
fn archive_index_key(shard: u16, archive_ts: u64, org_id: u64, job_id: u64) -> Vec<u8> {
  let mut out = archive_key(shard, archive_ts, org_id, job_id);
  out[RECORD_TAG_POS] = ARCHIVE_INDEX_TAG;
  out
}

/// Range covering every archive-index row of one shard.
fn archive_index_range(shard: u16) -> KeyRange {
  prefix_range(shard_prefix(ARCHIVE_INDEX_TAG, shard))
}

impl<B: KvClient> DdlQueue<B> {
  /// Archives one job after its terminal state was published.
  ///
  /// The lease is fenced in the same transaction as the move, so a worker
  /// whose lock was taken over cannot archive a job the new owner resumed.
  pub async fn archive<L: JobFence<B>>(
    &self,
    job: &DdlJob,
    lease: &L,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let shard = self.shard_of(job.org_id);
    if shard != lease.shard() {
      return Err(Error::LeaseLost);
    }
    let ts = self.backend.tso().await?;
    let mut mutation_li = lease.fence_mutation_li(ts, false, budget).await?;
    let active = active_key(shard, job.job_id, job.org_id);
    let archive = archive_key(shard, ts, job.org_id, job.job_id);
    let archive_index = archive_index_key(shard, ts, job.org_id, job.job_id);
    let mut terminal = job.clone();
    if !terminal.state.is_terminal() {
      terminal.state = DdlJobState::Done;
    }
    mutation_li.push(MutationEntry::delete(&active).with_assertion(Assertion::Exist));
    if job.kind == DdlKind::AddColumn {
      let ptr_key = add_col_ptr_key(job.org_id, job.db_id, job.table_id);
      mutation_li.push(MutationEntry::delete(&ptr_key));
    }
    mutation_li
      .push(MutationEntry::put(&archive, &terminal.encode()?).with_assertion(Assertion::NotExist));
    mutation_li.push(MutationEntry::put(&archive_index, &[]).with_assertion(Assertion::NotExist));
    match commit_mutation_li_at(&self.backend, mutation_li, ts, budget).await {
      Ok(_) => {}
      Err(Error::Kv(err)) if is_cas_conflict(&err) => return Err(Error::LeaseLost),
      Err(err) => return Err(err),
    }
    // A shard that keeps receiving jobs would otherwise retain every terminal
    // row forever. The cap is applied after the move so the move itself never
    // fails on a busy archive.
    self.prune_archive(shard, budget).await;
    Ok(())
  }

  /// Deletes the oldest archived jobs of one shard above the retention cap.
  ///
  /// The key-only archive index is scanned from the newest end to locate the
  /// retention boundary, then old pages are deleted by key and byte budget.
  /// History payloads are never read on this path. Pruning is best-effort: a
  /// failed cleanup must not fail the archive that already committed.
  async fn prune_archive(&self, shard: u16, budget: TimeoutBudget) {
    let ts = self.backend.tso().await;
    let Ok(ts) = ts else {
      log::warn!("DDL archive pruning skipped: timestamp unavailable");
      return;
    };
    let index_range = archive_index_range(shard);
    let (index_begin, index_end) = index_range.to_kv_bounds();
    // Walk newest-first in bounded `ARCHIVE_PRUNE_PAGE` chunks so no single
    // reverse scan exceeds the page cap.
    let mut rev_end = index_end.clone();
    let mut seen_cnt = 0usize;
    let boundary: Vec<u8>;
    loop {
      let remaining = SHARD_ARCHIVE_CAP.saturating_add(1).saturating_sub(seen_cnt);
      let limit = u32::try_from(remaining.min(ARCHIVE_PRUNE_PAGE as usize)).unwrap_or(ARCHIVE_PRUNE_PAGE);
      let page = self
        .backend
        .scan_reverse(ScanReq {
          begin: index_begin.clone(),
          end: rev_end.clone(),
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await;
      let Ok(page) = page else {
        log::warn!("DDL archive pruning skipped: reverse scan failed");
        return;
      };
      if page.is_empty() {
        return;
      }
      let short = page.len() < limit as usize;
      if seen_cnt + page.len() > SHARD_ARCHIVE_CAP {
        boundary = page[SHARD_ARCHIVE_CAP - seen_cnt].0.clone();
        break;
      }
      seen_cnt += page.len();
      if short {
        return;
      }
      rev_end = match page.last() {
        Some((key, _)) => key.clone(),
        None => return,
      };
    }
    // Delete every row up to and including the first excess key. The fixed
    // width key means appending a zero is the next possible key.
    let mut end = boundary;
    end.push(0);
    let mut cursor = index_begin;
    let mut spent = 0usize;
    while cursor < end && spent < ARCHIVE_PRUNE_BYTE_CNT {
      let page = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: ARCHIVE_PRUNE_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await;
      let Ok(page) = page else {
        log::warn!("DDL archive pruning skipped: scan failed");
        return;
      };
      if page.is_empty() {
        return;
      }
      cursor = page
        .last()
        .map(|(key, _)| {
          let mut next = key.clone();
          next.push(0);
          next
        })
        .unwrap_or(cursor);
      for chunk in page.chunks(ARCHIVE_PRUNE_BATCH) {
        let mut mutation_li = Vec::with_capacity(chunk.len().saturating_mul(2));
        for (index_key, _) in chunk {
          spent = spent.saturating_add(index_key.len());
          let mut history_key = index_key.clone();
          history_key[RECORD_TAG_POS] = ARCHIVE_TAG;
          mutation_li.push(MutationEntry::delete(&history_key).with_assertion(Assertion::Exist));
          mutation_li.push(MutationEntry::delete(index_key).with_assertion(Assertion::Exist));
        }
        match commit_mutation_li_at(&self.backend, mutation_li, ts, budget).await {
          Ok(_) => {}
          Err(Error::Kv(err)) if is_cas_conflict(&err) => {
            log::debug!("DDL archive pruning stopped on shard {shard}: concurrent deletion");
            return;
          }
          Err(err) => {
            log::warn!("DDL archive pruning stopped on shard {shard}: {err}");
            return;
          }
        }
        if spent >= ARCHIVE_PRUNE_BYTE_CNT {
          return;
        }
      }
    }
  }
}
