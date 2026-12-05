//! Single transactional commit kernel shared by the catalog and auto-id layers.
//!
//! Both layers previously hand-rolled an incomplete Percolator commit machine.
//! This module owns the one correct sequence: optional 1PC, `already_committed`
//! detection, a read-only primary probe for undetermined one-phase commits, and
//! no secondary rollback once phase two has started.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CheckTxnStatusReq, CommitReq, DEFAULT_LOCK_TTL_MS, KvClient, KvError, KvResult, MutationEntry,
  ONE_PC_MAX_MUTATION_CNT, PrewriteReq, RollbackReq,
};
use hipstr::LocalHipStr;

/// Metrics label of one internal catalog request.
pub const REQUEST_SOURCE: &str = "internal_catalog";

/// Reserves identifiers with a fresh transaction.
pub async fn commit_mutation_li<B: KvClient>(
  backend: &B,
  mutation_li: Vec<MutationEntry>,
  primary: &[u8],
  budget: TimeoutBudget,
) -> KvResult<u64> {
  let start_ts = backend.tso().await?;
  commit_mutation_li_at(backend, start_ts, mutation_li, primary, budget).await
}

/// Commits mutations that were read and validated at `start_ts`.
///
/// The caller must have performed every read of the transaction at the same
/// `start_ts`, so TiKV optimistic write-write detection covers the validated
/// keys instead of only the written ones.
pub async fn commit_mutation_li_at<B: KvClient>(
  backend: &B,
  start_ts: u64,
  mutation_li: Vec<MutationEntry>,
  primary: &[u8],
  budget: TimeoutBudget,
) -> KvResult<u64> {
  if mutation_li.is_empty() {
    return Ok(0);
  }
  let key_li: Vec<Vec<u8>> = mutation_li.iter().map(|entry| entry.key.clone()).collect();
  let total = mutation_li.len();
  // 1PC fuses prewrite and commit into one region and is capped by TiKV, so an
  // oversized or multi-region batch must use ordinary 2PC.
  let one_pc = total <= ONE_PC_MAX_MUTATION_CNT && single_region(backend, &mutation_li).await;
  let now = Instant::now();
  let resp = match backend
    .prewrite(PrewriteReq {
      mutation_li,
      primary: primary.to_vec(),
      secondary_li: Vec::new(),
      start_ts,
      lock_ttl: DEFAULT_LOCK_TTL_MS,
      txn_size: u64::try_from(total).unwrap_or(u64::MAX),
      min_commit_ts: 0,
      try_one_pc: one_pc,
      use_async_commit: false,
      max_commit_ts: 0,
      for_update_ts: 0,
      txn_source: 0,
      budget,
      now,
      request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
    })
    .await
  {
    Ok(resp) => resp,
    Err(err) => {
      if one_pc && let Some(commit_ts) = probe_primary_commit_ts(backend, primary, start_ts).await {
        return Ok(commit_ts);
      }
      // A deterministic conflict wrote no lock, so an explicit rollback would
      // only add a tombstone and a wasted Raft round trip.
      if !is_cas_conflict(&err) {
        rollback(backend, &key_li, start_ts).await;
      }
      return Err(err);
    }
  };
  if resp.already_committed_ts != 0 {
    return Ok(resp.already_committed_ts);
  }
  if resp.one_pc_commit_ts != 0 {
    return Ok(resp.one_pc_commit_ts);
  }
  let commit_ts = match backend.tso().await {
    Ok(ts) => ts.max(resp.min_commit_ts),
    Err(err) => {
      // No phase-two request was sent yet, so releasing the prewritten locks is
      // safe and prevents them from surviving until their TTL.
      rollback(backend, &key_li, start_ts).await;
      return Err(err);
    }
  };
  // Capture a fresh monotonic reading so the timeout check on `Commit` is not
  // evaluated against the timestamp taken before prewrite and `tso`.
  let now = Instant::now();
  match backend
    .commit(CommitReq {
      key_li,
      start_ts,
      commit_ts,
      primary: primary.to_vec(),
      budget,
      now,
      request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
    })
    .await
  {
    Ok(resp) => Ok(if resp.commit_ts != 0 {
      resp.commit_ts
    } else {
      commit_ts
    }),
    Err(err) => {
      // Phase two has started: the primary may already be committed. Never
      // send `BatchRollback` to the secondaries of an uncertain transaction.
      match probe_primary_commit_ts(backend, primary, start_ts).await {
        Some(verified_ts) => Ok(verified_ts),
        None => Err(err),
      }
    }
  }
}

/// Whether one failure means another writer won the optimistic CAS.
#[inline]
pub const fn is_cas_conflict(error: &KvError) -> bool {
  matches!(
    error,
    KvError::Conflict | KvError::KeyLocked(_) | KvError::Deadlock
  )
}

/// Read-only primary status probe used only for undetermined commits.
async fn probe_primary_commit_ts<B: KvClient>(
  backend: &B,
  primary: &[u8],
  start_ts: u64,
) -> Option<u64> {
  let status = backend
    .check_txn_status(CheckTxnStatusReq {
      primary: backend.keyspace().pack_key(primary),
      lock_ts: start_ts,
      caller_start_ts: start_ts,
      current_ts: start_ts.saturating_add(1),
      rollback_if_not_exist: false,
      resolving_pessimistic_lock: false,
      verify_is_primary: true,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await
    .ok()?;
  (status.commit_ts != 0).then_some(status.commit_ts)
}

/// Best-effort lock release with a clean budget.
async fn rollback<B: KvClient>(backend: &B, key_li: &[Vec<u8>], start_ts: u64) {
  let _ = backend
    .rollback(RollbackReq {
      key_li: key_li.to_vec(),
      start_ts,
      for_update_ts: 0,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    })
    .await;
}

/// Whether every mutation currently routes to one region.
async fn single_region<B: KvClient>(backend: &B, mutation_li: &[MutationEntry]) -> bool {
  let mut region_cnt = backend.region_cnt(mutation_li);
  if region_cnt == usize::MAX {
    region_cnt = backend
      .warm_region_cnt(mutation_li)
      .await
      .unwrap_or(usize::MAX);
  }
  region_cnt <= 1
}
