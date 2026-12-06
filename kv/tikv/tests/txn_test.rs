//! Transaction commit shapes, reads, timeouts and mock client contracts.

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

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv::{
  BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
  CommitKind, CommitReq, CommitResp, CoprBatch, CoprReq, DEFAULT_LOCK_TTL_MS, DestroyReq, FlushReq,
  GetReq, HeartbeatReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult, MockCluster,
  MockTiKvClient, MutationEntry, ONE_PC_MAX_MUTATION_CNT, PessimisticReq, PessimisticResp,
  PrewriteReq, PrewriteResp, ReadMode, ResolveLockReq, RollbackReq, Route, ScanReq, TiKvTxn,
  TxnCfg, TxnMode,
};
use anydb_kv_proto::kvrpcpb::Assertion;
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
fn block_on_sync<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(output) => output,
    Poll::Pending => panic!("mock transaction future must complete synchronously"),
  }
}

#[test]
fn one_phase_commit_is_atomic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"1");
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"v1")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);

    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"v1".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn multi_region_commit_uses_async_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let split = codec.pack_key(&row_key(1024, b"m"));
    assert!(cluster.split_region(&split).is_some());
    let low = row_key(1024, b"a");
    let high = row_key(1024, b"z");
    assert_eq!(
      cluster.region_cnt(&codec.pack_key(&low), &codec.pack_key(&high)),
      2
    );
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&low, b"1")?;
    txn.put(&high, b"2")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn optimistic_pipelined_flush_and_buffer_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"pipe");
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"flushed")?;
    assert_eq!(txn.flush_chunk().await?, 1);
    assert!(txn.state().flushed);
    assert_eq!(txn.state().generation, 1);
    let value_li = txn.buffer_batch_get(slice::from_ref(&key)).await?;
    assert_eq!(value_li[0], Some(b"flushed".to_vec()));
    let second = row_key(1024, b"pipe2");
    txn.put(&second, b"late")?;
    txn.commit().await?;
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"flushed".to_vec()));
    assert_eq!(reader.get(&second).await?, Some(b"late".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn flushed_key_deduplicates_and_preserves_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = row_key(1024, b"dedup-a");
    let second = row_key(1024, b"dedup-b");
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&first, b"1")?;
    txn.put(&second, b"2")?;
    txn.flush_chunk().await?;
    txn.put(&first, b"3")?;
    txn.flush_chunk().await?;
    assert_eq!(
      txn.state().flushed_key_li(),
      &[first.clone(), second.clone()]
    );
    assert!(txn.state().is_flushed_key(&first));
    txn.commit().await?;
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&first).await?, Some(b"3".to_vec()));
    assert_eq!(reader.get(&second).await?, Some(b"2".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale");
    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"fresh")?;
    writer.commit().await?;

    cluster.set_stale_not_ready(true);
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Optimistic, ReadMode::StaleRead),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"fresh".to_vec()));
    assert_eq!(cluster.stale_fallback_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_prewrite_then_commit_writes_prewritten_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let kept = row_key(1024, b"prewrite");
    let removed = row_key(1024, b"removed");
    let start_ts = cluster.tso_one();
    let mutation_li = vec![
      MutationEntry::put(&kept, b"prewritten"),
      MutationEntry::delete(&removed),
    ];
    client
      .prewrite(PrewriteReq {
        mutation_li,
        primary: kept.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: 1_000,
        txn_size: 2,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let commit_ts = cluster.tso_one();
    client
      .commit(CommitReq {
        key_li: vec![kept.clone(), removed.clone()],
        start_ts,
        commit_ts,
        primary: kept.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&kept).await?, Some(b"prewritten".to_vec()));
    assert_eq!(reader.get(&removed).await?, None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale-direct");
    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"value")?;
    writer.commit().await?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let ts = cluster.tso_one();
    cluster.set_stale_not_ready(true);
    for mode in [ReadMode::StaleRead, ReadMode::Follower] {
      let value_li = client
        .get(GetReq {
          key_li: vec![key.clone()],
          ts,
          mode,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      assert_eq!(value_li[0], Some(b"value".to_vec()));
    }
    assert_eq!(cluster.stale_fallback_cnt(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

fn prewrite_req(key: &[u8], assertion: Option<Assertion>, start_ts: u64) -> PrewriteReq {
  PrewriteReq {
    mutation_li: vec![match assertion {
      Some(assertion) => MutationEntry::put(key, b"next").with_assertion(assertion),
      None => MutationEntry::put(key, b"next"),
    }],
    primary: key.to_vec(),
    secondary_li: Vec::new(),
    start_ts,
    lock_ttl: DEFAULT_LOCK_TTL_MS,
    txn_size: 1,
    min_commit_ts: 0,
    try_one_pc: false,
    use_async_commit: false,
    max_commit_ts: 0,
    for_update_ts: 0,
    txn_source: 0,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  }
}

#[test]
fn mock_prewrite_enforces_assertion_and_write_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = row_key(1024, b"assert");
    let physical = codec.pack_key(&key);
    cluster.commit_write(vec![(physical.clone(), Some(b"old".to_vec()))], 1, 2, 0);

    let not_exist = client
      .prewrite(prewrite_req(&key, Some(Assertion::NotExist), 10))
      .await;
    assert!(matches!(not_exist, Err(KvError::Conflict)));

    let missing = row_key(1024, b"absent");
    let exist = client
      .prewrite(prewrite_req(&missing, Some(Assertion::Exist), 10))
      .await;
    assert!(matches!(exist, Err(KvError::Conflict)));

    let present = client
      .prewrite(prewrite_req(&key, Some(Assertion::Exist), 10))
      .await;
    assert!(present.is_ok());

    // A version committed after `start_ts` is a write conflict even without an
    // assertion, matching TiKV's optimistic prewrite check.
    let stale = client.prewrite(prewrite_req(&key, None, 1)).await;
    assert!(matches!(stale, Err(KvError::Conflict)));
    Ok(())
  })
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

  fn uses_encoded_plan(&self) -> bool {
    self.inner.uses_encoded_plan()
  }

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    self.inner.warm_range(start, end).await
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

    let reader = TiKvTxn::begin_mock(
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
  block_on_sync(async {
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
  })?;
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
fn cancelled_commit_does_not_release_secondaries() -> TestResult {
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
