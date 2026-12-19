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

#[cfg(test)]
mod tests {
  use core::future::Future;
  use std::{
    cell::RefCell,
    pin::pin,
    task::{Context, Poll, Waker},
  };

  use anydb_base::{AdaptiveWindow, KeyspaceId, WindowCfg};
  use hio::{MockRuntime, yield_now};

  use super::*;
  use crate::{
    CoprBatch, KeyspaceCodec, KvResult,
    backend::{
      BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
      CommitResp, CoprReq, DestroyReq, FlushReq, GetReq, HeartbeatReq, KvIdentity, KvTxnRpc,
      PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp, ResolveLockReq, Route, ScanReq,
    },
    txn::TxnHeartbeatHub,
  };

  #[derive(Debug, PartialEq, Eq)]
  struct KeyCapture {
    outer: usize,
    first: usize,
    len: usize,
  }

  impl KeyCapture {
    fn new(key_li: &[Vec<u8>]) -> Self {
      Self {
        outer: key_li.as_ptr() as usize,
        first: key_li.first().map(|key| key.as_ptr() as usize).unwrap_or(0),
        len: key_li.len(),
      }
    }
  }

  #[derive(Clone)]
  struct TestClient {
    keyspace: KeyspaceCodec,
    window: Rc<AdaptiveWindow>,
    commit_li: Rc<RefCell<Vec<KeyCapture>>>,
    rollback_li: Rc<RefCell<Vec<KeyCapture>>>,
    pessimistic_rollback_li: Rc<RefCell<Vec<KeyCapture>>>,
  }

  impl TestClient {
    fn new() -> Self {
      Self {
        keyspace: KeyspaceCodec::new(KeyspaceId::new(1).expect("keyspace id"), "r9k16c"),
        window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
        commit_li: Rc::new(RefCell::new(Vec::new())),
        rollback_li: Rc::new(RefCell::new(Vec::new())),
        pessimistic_rollback_li: Rc::new(RefCell::new(Vec::new())),
      }
    }
  }

  fn unused<T>() -> KvResult<T> {
    Err(KvError::Coprocessor("unused backend entry"))
  }

  impl KvIdentity for TestClient {
    fn keyspace(&self) -> &KeyspaceCodec {
      &self.keyspace
    }

    fn cluster_id(&self) -> u64 {
      1
    }
  }

  impl KvTxnRpc for TestClient {
    async fn prewrite(&self, _req: PrewriteReq) -> KvResult<PrewriteResp> {
      unused()
    }

    async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
      self
        .commit_li
        .borrow_mut()
        .push(KeyCapture::new(&req.key_li));
      Ok(CommitResp {
        commit_ts: req.commit_ts,
      })
    }

    async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
      self
        .rollback_li
        .borrow_mut()
        .push(KeyCapture::new(&req.key_li));
      Ok(())
    }

    async fn pessimistic_lock(&self, _req: PessimisticReq) -> KvResult<PessimisticResp> {
      unused()
    }

    async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
      self
        .pessimistic_rollback_li
        .borrow_mut()
        .push(KeyCapture::new(&req.key_li));
      Ok(())
    }

    async fn check_secondary_lock(&self, _req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
      unused()
    }

    async fn check_txn_status(&self, _req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
      unused()
    }

    async fn resolve_lock(&self, _req: ResolveLockReq) -> KvResult<()> {
      unused()
    }

    async fn heartbeat(&self, _req: HeartbeatReq) -> KvResult<u64> {
      unused()
    }

    async fn flush(&self, _req: FlushReq) -> KvResult<()> {
      unused()
    }

    async fn buffer_get(&self, _req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
      unused()
    }
  }

  impl KvClient for TestClient {
    async fn tso(&self) -> KvResult<u64> {
      Ok(100)
    }

    async fn get(&self, _req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
      unused()
    }

    async fn scan(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
      unused()
    }

    async fn scan_reverse(&self, _req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
      unused()
    }

    async fn get_store_safe_ts(
      &self,
      _store_id: u64,
      _start: &[u8],
      _end: &[u8],
      _budget: TimeoutBudget,
      _now: Instant,
    ) -> KvResult<u64> {
      unused()
    }

    async fn coprocessor(&self, _req: CoprReq) -> KvResult<CoprBatch> {
      unused()
    }

    async fn destroy_range(&self, _req: DestroyReq) -> KvResult<()> {
      unused()
    }

    fn route(&self, _start: &[u8], _end: &[u8]) -> Vec<Route> {
      Vec::new()
    }

    fn window(&self, _store_id: u64) -> Rc<AdaptiveWindow> {
      Rc::clone(&self.window)
    }

    fn route_prefix(&self, _start: &[u8], _end: &[u8], _max_region: usize) -> Vec<Route> {
      Vec::new()
    }

    fn route_suffix(&self, _lower: &[u8], _upper: &[u8], _max_region: usize) -> Vec<Route> {
      Vec::new()
    }

    async fn warm_prefix(&self, _start: &[u8], _end: &[u8], _max_region: usize, __budget: TimeoutBudget) -> KvResult<()> {
      unused()
    }

    async fn warm_suffix(&self, _lower: &[u8], _upper: &[u8], _max_region: usize, __budget: TimeoutBudget) -> KvResult<()> {
      unused()
    }

    fn region_cnt(&self, _key_li: &[&[u8]]) -> Option<usize> {
      Some(2)
    }

    async fn warm_region_cnt(&self, _key_li: &[&[u8]]) -> KvResult<usize> {
      Ok(2)
    }

    fn heartbeat_hub(&self) -> Option<Rc<TxnHeartbeatHub<Self>>> {
      None
    }
  }

  fn large_key_li() -> Vec<Vec<u8>> {
    (0..512)
      .map(|idx| format!("k{idx:03}").into_bytes())
      .collect()
  }

  fn commit_req(key_li: Vec<Vec<u8>>) -> CommitReq {
    CommitReq {
      key_li,
      start_ts: 100,
      commit_ts: 101,
      primary: b"k000".to_vec(),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    }
  }

  fn poll_inline<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => out,
      Poll::Pending => panic!("inline fallback unexpectedly yielded"),
    }
  }

  #[test]
  fn r9k16c_spawn_commit_moves_large_key_list_without_copy() {
    let rt = MockRuntime::new().expect("runtime");
    rt.block_on(async {
      let client = TestClient::new();
      let key_li = large_key_li();
      let expected = KeyCapture::new(&key_li);
      spawn_commit(client.clone(), commit_req(key_li)).await;
      for _ in 0..64 {
        if !client.commit_li.borrow().is_empty() {
          break;
        }
        yield_now().await;
      }
      let records = client.commit_li.borrow();
      assert_eq!(records.len(), 1);
      assert_eq!(records[0], expected);
    });
  }

  #[test]
  fn r9k16c_spawn_commit_fallback_without_executor_completes() {
    let client = TestClient::new();
    let key_li = large_key_li();
    let expected = KeyCapture::new(&key_li);
    poll_inline(spawn_commit(client.clone(), commit_req(key_li)));
    let records = client.commit_li.borrow();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0], expected);
  }

  #[test]
  fn r9k16c_spawn_cleanup_moves_key_list_without_copy() {
    let rt = MockRuntime::new().expect("runtime");
    rt.block_on(async {
      let client = TestClient::new();
      let rollback_key_li = large_key_li();
      let rollback_expected = KeyCapture::new(&rollback_key_li);
      let pessimistic_key_li = large_key_li();
      let pessimistic_expected = KeyCapture::new(&pessimistic_key_li);
      spawn_rollback(client.clone(), rollback_key_li, 100, 0).await;
      spawn_pessimistic_rollback(client.clone(), pessimistic_key_li, 100, 0).await;
      for _ in 0..64 {
        if !client.rollback_li.borrow().is_empty()
          && !client.pessimistic_rollback_li.borrow().is_empty()
        {
          break;
        }
        yield_now().await;
      }
      let rollback_li = client.rollback_li.borrow();
      assert_eq!(rollback_li.len(), 1);
      assert_eq!(rollback_li[0], rollback_expected);
      let pessimistic_li = client.pessimistic_rollback_li.borrow();
      assert_eq!(pessimistic_li.len(), 1);
      assert_eq!(pessimistic_li[0], pessimistic_expected);
    });
  }

  #[test]
  fn r9k16c_spawn_cleanup_fallback_without_executor_completes() {
    let client = TestClient::new();
    let rollback_key_li = large_key_li();
    let rollback_expected = KeyCapture::new(&rollback_key_li);
    let pessimistic_key_li = large_key_li();
    let pessimistic_expected = KeyCapture::new(&pessimistic_key_li);
    poll_inline(spawn_rollback(client.clone(), rollback_key_li, 100, 0));
    poll_inline(spawn_pessimistic_rollback(
      client.clone(),
      pessimistic_key_li,
      100,
      0,
    ));
    let rollback_li = client.rollback_li.borrow();
    assert_eq!(rollback_li.len(), 1);
    assert_eq!(rollback_li[0], rollback_expected);
    let pessimistic_li = client.pessimistic_rollback_li.borrow();
    assert_eq!(pessimistic_li.len(), 1);
    assert_eq!(pessimistic_li[0], pessimistic_expected);
  }
}
