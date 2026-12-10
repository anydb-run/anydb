//! Commit-shape helpers and background commit tasks.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use hio::{spawn_local_in, try_spawn_local_in};
use ihash::{HashSet, HashSetExt};

use super::MutationEntry;
use crate::{
  backend::{CommitReq, KvClient, RollbackReq},
  error::KvError,
};

/// Whether every held pessimistic lock has a matching prewrite mutation.
pub(super) fn lock_li_covered(lock_li: &[Vec<u8>], entry_li: &[MutationEntry]) -> bool {
  if lock_li.is_empty() {
    return true;
  }
  let mut key_set = HashSet::with_capacity(entry_li.len());
  for entry in entry_li {
    key_set.insert(entry.key.as_slice());
  }
  lock_li.iter().all(|key| key_set.contains(key.as_slice()))
}

/// Whether a transport failure leaves the commit outcome undetermined.
pub(super) fn commit_outcome_unknown(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Timeout(_)
      | KvError::RegionError(_)
      | KvError::Grpc(_)
      | KvError::Flow(_)
      | KvError::Base(_)
  )
}

/// Whether the calling thread has a local executor to host phase two.
///
/// A zero-sized probe task avoids cloning a commit request just to discover
/// that no executor exists.
pub(super) fn local_executor_ready() -> bool {
  try_spawn_local_in(OLTP_GROUP, async {}).is_ok()
}

/// Spawns the async-commit phase two on the caller's local executor.
///
/// The request moves into the task, so phase two never clones the key list or
/// the request envelope.
pub(super) fn spawn_commit<C: KvClient + Clone + 'static>(client: C, req: CommitReq) {
  let _task = spawn_local_in(OLTP_GROUP, async move {
    let _ = client.commit(req).await;
  });
}

/// Spawns a background rollback for a transaction that vanished during commit.
pub(super) fn spawn_rollback<C: KvClient + Clone + 'static>(
  client: C,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  for_update_ts: u64,
) {
  let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _ = client
      .rollback(RollbackReq {
        key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  });
}
