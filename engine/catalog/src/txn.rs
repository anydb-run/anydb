//! Transaction kernel adapter shared by the catalog and auto-id layers.
//!
//! Every internal metadata mutation runs through the one Percolator state
//! machine in [`TiKvTxn`]: one-phase commit, async commit, undetermined-commit
//! probing and lock release are no longer duplicated here.

use anydb_base::TimeoutBudget;
use anydb_kv::{KvClient, KvError, KvResult, MutOp, MutationEntry, TiKvTxn, TxnCfg};

/// Metrics label of one internal catalog request.
pub const REQUEST_SOURCE: &str = "internal_catalog";

/// Reserves identifiers with a fresh transaction.
///
/// `request_source` labels the commit with the calling subsystem so billing and
/// request tracing never attribute auto-id, DDL or index writes to the catalog.
pub async fn commit_mutation_li<B: KvClient + Clone + 'static>(
  backend: &B,
  mutation_li: Vec<MutationEntry>,
  primary: &[u8],
  budget: TimeoutBudget,
  request_source: &'static str,
) -> KvResult<u64> {
  let start_ts = backend.tso().await?;
  commit_mutation_li_at(
    backend,
    start_ts,
    mutation_li,
    primary,
    budget,
    request_source,
  )
  .await
}

/// Commits mutations that were read and validated at `start_ts`.
///
/// The caller must have performed every read of the transaction at the same
/// `start_ts`, so TiKV optimistic write-write detection covers the validated
/// keys instead of only the written ones.
pub async fn commit_mutation_li_at<B: KvClient + Clone + 'static>(
  backend: &B,
  start_ts: u64,
  mutation_li: Vec<MutationEntry>,
  primary: &[u8],
  budget: TimeoutBudget,
  request_source: &'static str,
) -> KvResult<u64> {
  if mutation_li.is_empty() {
    return Ok(0);
  }
  // Lock-only mutations leave live locks until phase two completes, so sequential
  // DDL/catalog stages must commit them synchronously instead of spawning phase two.
  let mut cfg = TxnCfg::optimistic();
  cfg.forbid_async_commit = mutation_li
    .iter()
    .any(|entry| matches!(entry.op, MutOp::Lock | MutOp::SharedLock));
  let mut txn = TiKvTxn::begin_at(backend.clone(), cfg, budget, start_ts)
    .await?
    .with_request_source(request_source);
  txn.record_mutation_li(mutation_li, primary)?;
  Ok(txn.commit().await?.commit_ts)
}

/// Whether one failure means another writer won the optimistic CAS.
#[inline]
pub const fn is_cas_conflict(error: &KvError) -> bool {
  matches!(
    error,
    KvError::Conflict
      | KvError::WriteConflict { .. }
      | KvError::KeyLocked(_)
      | KvError::Deadlock
      // A failed `NotExist` assertion means a concurrent CAS already created
      // the row this writer expected to own.
      | KvError::AlreadyExist
  )
}
