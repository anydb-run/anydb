//! Transaction commit shapes, phase-two replay and heartbeat behavior.

use std::{
  cell::{Cell, RefCell},
  error,
  future::{Future, pending},
  pin::pin,
  rc::Rc,
  slice,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  CommitKind, CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity,
  KvResult, ONE_PC_MAX_MUTATION_CNT, ReadMode, Route, ScanReq, TiKvTxn, TxnCfg, TxnMode,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_tuple::encode_i64;
use hio::{MockRuntime, Runtime, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn cfg(mode: TxnMode, read_mode: ReadMode) -> TxnCfg {
  TxnCfg {
    mode,
    read_mode,
    ..TxnCfg::new()
  }
}

/// Drives a mock transaction future without entering a `hio` executor context.
///
/// Returns `None` when the future suspends; the mock commit path must never do
/// so without an executor.
fn block_on_sync<F: Future>(fut: F) -> Option<F::Output> {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(output) => Some(output),
    Poll::Pending => None,
  }
}

/// RPC requests recorded by [`RpcClient`].
#[derive(Clone, Default)]
struct RpcLog {
  commit_cnt: Rc<Cell<u64>>,
  commit_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  rollback_cnt: Rc<Cell<u64>>,
  rollback_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  batch_rollback_cnt: Rc<Cell<u64>>,
  batch_rollback_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  commit_fail: Rc<Cell<bool>>,
  commit_hang: Rc<Cell<bool>>,
  status_fail: Rc<Cell<bool>>,
  heartbeat_fail_cnt: Rc<Cell<u32>>,
  heartbeat_fail_seen: Rc<Cell<u32>>,
  heartbeat_ok_cnt: Rc<Cell<u32>>,
}

/// Mock RPC driver over one [`MockCluster`] that records phase-two requests.
///
/// The mock client's `commit` drops every lock of the transaction, which would
/// hide a leaked read-only `FOR UPDATE` lock. This driver commits only the
/// keys carried by the commit request and leaves every other pessimistic lock
/// in place, matching TiKV.
struct RpcClient {
  inner: MockTiKvClient,
  log: RpcLog,
}

impl RpcClient {
  fn new(cluster: MockCluster, codec: KeyspaceCodec) -> (Self, RpcLog) {
    let log = RpcLog::default();
    (
      Self {
        inner: MockTiKvClient::new(cluster, codec),
        log: log.clone(),
      },
      log,
    )
  }
}

impl Clone for RpcClient {
  fn clone(&self) -> Self {
    Self {
      inner: MockTiKvClient::new(self.inner.cluster().clone(), self.inner.keyspace().clone()),
      log: self.log.clone(),
    }
  }
}

impl KvIdentity for RpcClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for RpcClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

impl KvTxnRpc for RpcClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    if self.log.commit_hang.get() {
      return pending().await;
    }
    if self.log.commit_fail.get() {
      return Err(KvError::Timeout(TimeoutKind::Statement));
    }
    self
      .log
      .commit_cnt
      .set(self.log.commit_cnt.get().saturating_add(1));
    self.log.commit_key_li.borrow_mut().clone_from(&req.key_li);
    let cluster = self.inner.cluster();
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.inner.keyspace().pack_key(key))
      .collect();
    let write_li = cluster
      .prewrite_write_li(req.start_ts)
      .into_iter()
      .filter(|(physical, _)| physical_li.contains(physical))
      .collect();
    cluster.commit_write(write_li, req.start_ts, req.commit_ts, 0);
    // Only committed keys release their pessimistic lock; a read-only lock
    // outside the phase-two list stays until an explicit rollback.
    for physical in &physical_li {
      cluster.release_lock(physical, req.start_ts, u64::MAX);
    }
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self
      .log
      .batch_rollback_cnt
      .set(self.log.batch_rollback_cnt.get().saturating_add(1));
    self
      .log
      .batch_rollback_key_li
      .borrow_mut()
      .clone_from(&req.key_li);
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self
      .log
      .rollback_cnt
      .set(self.log.rollback_cnt.get().saturating_add(1));
    self
      .log
      .rollback_key_li
      .borrow_mut()
      .clone_from(&req.key_li);
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    if self.log.status_fail.get() {
      return Err(KvError::RegionError("status probe unavailable"));
    }
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let seen = self.log.heartbeat_fail_seen.get();
    if seen < self.log.heartbeat_fail_cnt.get() {
      self.log.heartbeat_fail_seen.set(seen.saturating_add(1));
      return Err(KvError::RegionError("transient heartbeat failure"));
    }
    self
      .log
      .heartbeat_ok_cnt
      .set(self.log.heartbeat_ok_cnt.get().saturating_add(1));
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

#[test]
fn for_update_lock_is_released_by_two_phase_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let written = row_key(1024, b"2pc-written");
    let locked = row_key(1024, b"2pc-locked");
    let mut txn = TiKvTxn::begin_at(
      client,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
      100,
    )
    .await?;
    txn.put(&written, b"value")?;
    txn.lock(slice::from_ref(&locked), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);

    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::TwoPc);
    // The read-only lock is not covered by a prewrite mutation, so commit must
    // roll it back explicitly instead of leaking it until its lease expires.
    assert_eq!(log.rollback_cnt.get(), 1);
    assert_eq!(*log.rollback_key_li.borrow(), vec![locked.clone()]);
    assert_eq!(cluster.lock_cnt(), 0, "2PC leaked a FOR UPDATE lock");
    assert_eq!(log.commit_cnt.get(), 1);
    assert_eq!(*log.commit_key_li.borrow(), vec![written.clone()]);

    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&written).await?, Some(b"value".to_vec()));
    assert_eq!(reader.get(&locked).await?, None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn async_commit_outside_hio_sends_every_phase_two_key() -> TestResult {
  // No `hio` runtime is entered: the synchronous fallback must send the whole
  // phase-two list collected before the buffer was taken, never an empty one.
  let Some(result) = block_on_sync(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let key_li: Vec<Vec<u8>> = (0..=ONE_PC_MAX_MUTATION_CNT)
      .map(|idx| row_key(1024, format!("async-{idx}").as_bytes()))
      .collect();
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    for (idx, key) in key_li.iter().enumerate() {
      txn.put(key, format!("value-{idx}").as_bytes())?;
    }

    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    assert_eq!(log.commit_cnt.get(), 1);
    assert_eq!(*log.commit_key_li.borrow(), key_li);
    for (idx, key) in key_li.iter().enumerate() {
      assert_eq!(
        cluster.get_value(&codec.pack_key(key), outcome.commit_ts),
        Some(format!("value-{idx}").into_bytes())
      );
    }
    Ok::<(), KvError>(())
  }) else {
    return Err("synchronous commit must not suspend".into());
  };
  result?;
  Ok(())
}

#[test]
fn undetermined_commit_blocks_rollback_and_drop() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let low = row_key(1024, b"undetermined-a");
    let high = row_key(1024, b"undetermined-z");
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    txn.put(&low, b"1")?;
    txn.put(&high, b"2")?;
    // A pipelined flush forces classic 2PC, so the commit round is synchronous
    // even inside a `hio` runtime.
    txn.flush_chunk().await?;
    log.commit_fail.set(true);
    log.status_fail.set(true);

    let err = txn.commit().await.expect_err("commit must fail");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert!(txn.state().commit_attempted);
    assert!(txn.state().commit_undetermined);
    assert!(!txn.state().is_active());
    assert!(txn.rollback().await.is_err(), "rollback must be refused");
    drop(txn);
    sleep(Duration::from_millis(20)).await;
    assert_eq!(log.batch_rollback_cnt.get(), 0, "secondary rollback sent");
    assert_eq!(log.rollback_cnt.get(), 0, "pessimistic rollback sent");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_commit_does_not_release_secondary_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let low = row_key(1024, b"cancel-a");
    let high = row_key(1024, b"cancel-z");
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    txn.put(&low, b"1")?;
    txn.put(&high, b"2")?;
    // A pipelined flush forces classic 2PC, so the commit round is explicit.
    txn.flush_chunk().await?;
    log.commit_hang.set(true);

    {
      let mut commit = pin!(txn.commit());
      let mut cx = Context::from_waker(Waker::noop());
      assert!(commit.as_mut().poll(&mut cx).is_pending());
    }
    // The commit request was issued, so cancelling the future must leave the
    // prewritten locks for the primary lock resolver.
    assert!(txn.state().commit_attempted);
    drop(txn);
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      log.batch_rollback_cnt.get(),
      0,
      "cancelled commit rolled back secondaries"
    );
    assert_eq!(
      log.rollback_cnt.get(),
      0,
      "cancelled commit released lock-only keys"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn rollback_splits_read_only_lock_and_written_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let written = row_key(1024, b"split-written");
    let locked = row_key(1024, b"split-locked");
    let mut txn = TiKvTxn::begin_at(
      client,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
      100,
    )
    .await?;
    txn.put(&written, b"value")?;
    txn.lock(slice::from_ref(&locked), false).await?;
    txn.rollback().await?;
    // The read-only lock is released through `PessimisticRollback`; only the
    // written key carries a rollback tombstone.
    assert_eq!(log.rollback_cnt.get(), 1);
    assert_eq!(*log.rollback_key_li.borrow(), vec![locked]);
    assert_eq!(log.batch_rollback_cnt.get(), 1);
    assert_eq!(*log.batch_rollback_key_li.borrow(), vec![written]);
    assert_eq!(cluster.lock_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn rollback_of_read_only_lock_sends_no_batch_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec);
    let key = row_key(1024, b"read-only");
    let mut txn = TiKvTxn::begin_at(
      client,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
      100,
    )
    .await?;
    txn.ensure_primary(&key);
    txn.lock(slice::from_ref(&key), false).await?;
    txn.rollback().await?;
    assert_eq!(log.rollback_cnt.get(), 1);
    assert_eq!(log.batch_rollback_cnt.get(), 0);
    assert_eq!(cluster.lock_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn heartbeat_retries_transient_failure() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    log.heartbeat_fail_cnt.set(3);
    let key = row_key(1024, b"hb-retry");
    let mut txn = TiKvTxn::begin_at(
      client,
      TxnCfg {
        mode: TxnMode::Pessimistic,
        lock_ttl_cap_ms: 30,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
      100,
    )
    .await?;
    txn.put(&key, b"v")?;
    txn.lock(slice::from_ref(&key), false).await?;
    let mut waited = 0_u32;
    while log.heartbeat_ok_cnt.get() == 0 && waited < 200 {
      sleep(Duration::from_millis(10)).await;
      waited = waited.saturating_add(1);
    }
    assert!(
      log.heartbeat_fail_seen.get() >= 3,
      "the heartbeat task stopped after the first transient failure"
    );
    assert!(log.heartbeat_ok_cnt.get() > 0, "heartbeat never recovered");
    assert!(
      cluster
        .lock_ttl(&codec.pack_key(&key))
        .is_some_and(|ttl| ttl >= 30)
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
