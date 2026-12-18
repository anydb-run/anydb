//! Commit-shape helpers and background commit tasks.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use hio::try_spawn_local_in;

use crate::{
  backend::{CommitReq, KvClient, RollbackReq},
  error::KvError,
};

/// Whether a transport failure leaves the commit outcome undetermined.
pub(super) fn commit_outcome_unknown(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Timeout(_)
      | KvError::RegionError(_)
      | KvError::Undetermined
      | KvError::Grpc(_)
      | KvError::Flow(_)
      | KvError::Base(_)
  )
}

/// Spawns the async-commit phase two on the caller's local executor.
///
/// The request moves into the task, so phase two never clones the key list or
/// the request envelope on the fast path. A core without a running executor
/// issues the commit inline instead of panicking or dropping phase two.
pub(super) async fn spawn_commit<C: KvClient + Clone + 'static>(client: C, req: CommitReq) {
  let task_client = client.clone();
  let task_req = req.clone();
  let spawned = try_spawn_local_in(OLTP_GROUP, async move {
    let _ = task_client.commit(task_req).await;
  });
  if spawned.is_err() {
    let _ = client.commit(req).await;
  }
}

/// Spawns a background rollback for a transaction that vanished during commit.
///
/// A core without a running executor runs the rollback inline so the written
/// keys still receive their tombstone.
pub(super) async fn spawn_rollback<C: KvClient + Clone + 'static>(
  client: C,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  for_update_ts: u64,
) {
  let task_client = client.clone();
  let task_key_li = key_li.clone();
  let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _ = task_client
      .rollback(RollbackReq {
        key_li: task_key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  });
  if spawned.is_err() {
    let _ = client
      .rollback(RollbackReq {
        key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  }
}

/// Releases read-only pessimistic locks on the background group.
///
/// A fused commit already answered the caller, so a cross-region cleanup must
/// never extend the commit latency. A core without a running executor releases
/// them inline instead of leaving the leases behind.
pub(super) async fn spawn_pessimistic_rollback<C: KvClient + Clone + 'static>(
  client: C,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  for_update_ts: u64,
) {
  let task_client = client.clone();
  let task_key_li = key_li.clone();
  let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _ = task_client
      .pessimistic_rollback(RollbackReq {
        key_li: task_key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  });
  if spawned.is_err() {
    let _ = client
      .pessimistic_rollback(RollbackReq {
        key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  }
}
