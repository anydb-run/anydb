//! Commit-shape helpers and background commit tasks.

use std::{cell::Cell, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use hio::try_spawn_local_in;

use crate::{
  backend::{CommitReq, KvClient, RollbackReq},
  error::KvError,
};

/// Shared handoff slot that moves one payload either into the spawned task or
/// back to the inline fallback without cloning it.
struct MoveSlot<T> {
  value: Rc<Cell<Option<T>>>,
}

impl<T> MoveSlot<T> {
  /// Creates the task-side and caller-side handles to one payload.
  fn new(value: T) -> (Self, Self) {
    let value = Rc::new(Cell::new(Some(value)));
    (
      Self {
        value: Rc::clone(&value),
      },
      Self { value },
    )
  }

  /// Takes the payload once; the other side observes `None`.
  fn take(&self) -> Option<T> {
    self.value.take()
  }
}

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
  let (task_slot, fallback_slot) = MoveSlot::new(req);
  let spawned = try_spawn_local_in(OLTP_GROUP, async move {
    let Some(task_req) = task_slot.take() else {
      return;
    };
    let _ = task_client.commit(task_req).await;
  });
  if spawned.is_err()
    && let Some(req) = fallback_slot.take()
  {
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
  let (task_slot, fallback_slot) = MoveSlot::new(key_li);
  let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let Some(task_key_li) = task_slot.take() else {
      return;
    };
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
  if spawned.is_err()
    && let Some(key_li) = fallback_slot.take()
  {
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
  let (task_slot, fallback_slot) = MoveSlot::new(key_li);
  let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let Some(task_key_li) = task_slot.take() else {
      return;
    };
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
  if spawned.is_err()
    && let Some(key_li) = fallback_slot.take()
  {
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
