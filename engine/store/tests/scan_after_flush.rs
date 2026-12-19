//! Range scans over a transaction that already flushed a pipelined chunk.
//!
//! A flushed chunk lives in KV at the transaction start timestamp, so the scan
//! merges those keys with the statement snapshot and the local overlay instead
//! of refusing the read.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;
type Pair = (Vec<u8>, Vec<u8>);

async fn begin(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin(MockTiKvClient::new(cluster.clone(), codec), cfg).await?)
}

fn key(index: usize) -> Vec<u8> {
  format!("k{index:02}").into_bytes()
}

fn value_of<'a>(pair_li: &'a [Pair], target: &[u8]) -> Option<&'a [u8]> {
  pair_li
    .iter()
    .find(|(candidate, _)| candidate.as_slice() == target)
    .map(|(_, value)| value.as_slice())
}

fn key_li(pair_li: &[Pair]) -> Vec<Vec<u8>> {
  pair_li.iter().map(|(key, _)| key.clone()).collect()
}

async fn seed(cluster: &MockCluster) -> TestResult {
  let mut seed = begin(cluster, SqlTxnCfg::new().optimistic()).await?;
  for index in 0..10 {
    seed.put(&key(index), b"base")?;
  }
  seed.commit().await?;
  Ok(())
}

#[test]
fn flushed_chunk_is_visible_to_forward_reverse_and_limited_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed(&cluster).await?;
    let mut writer = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    writer.put(&key(1), b"one")?;
    writer.put(&key(5), b"five")?;
    writer.put(&key(8), b"eight")?;
    writer.delete(&key(3))?;
    writer.delete(&key(7))?;
    writer.put(&key(10), b"ten")?;
    writer.flush_chunk().await?;
    assert!(writer.is_flushed());

    let forward = writer.scan(b"k00", b"k11", 0).await?;
    assert_eq!(
      key_li(&forward),
      vec![
        key(0),
        key(1),
        key(2),
        key(4),
        key(5),
        key(6),
        key(8),
        key(9),
        key(10),
      ]
    );
    assert_eq!(value_of(&forward, &key(1)), Some(b"one".as_slice()));
    assert_eq!(value_of(&forward, &key(5)), Some(b"five".as_slice()));
    assert_eq!(value_of(&forward, &key(10)), Some(b"ten".as_slice()));
    assert_eq!(value_of(&forward, &key(3)), None);
    assert_eq!(value_of(&forward, &key(7)), None);

    let reverse = writer.scan_reverse(b"k00", b"k11", 0).await?;
    let mut expected_reverse = key_li(&forward);
    expected_reverse.reverse();
    assert_eq!(key_li(&reverse), expected_reverse);
    assert_eq!(value_of(&reverse, &key(8)), Some(b"eight".as_slice()));

    let limited = writer.scan(b"k00", b"k11", 5).await?;
    assert_eq!(
      key_li(&limited),
      vec![key(0), key(1), key(2), key(4), key(5)]
    );
    let limited_reverse = writer.scan_reverse(b"k00", b"k11", 4).await?;
    assert_eq!(
      key_li(&limited_reverse),
      vec![key(10), key(9), key(8), key(6)]
    );

    // Local overlay writes after the flush still win over flushed values.
    writer.put(&key(6), b"overlay")?;
    writer.delete(&key(8))?;
    let merged = writer.scan(b"k00", b"k11", 0).await?;
    assert_eq!(value_of(&merged, &key(6)), Some(b"overlay".as_slice()));
    assert_eq!(value_of(&merged, &key(8)), None);

    let mut reader = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    let before_commit = reader.scan(b"k00", b"k11", 0).await?;
    assert_eq!(before_commit.len(), 10);
    assert_eq!(value_of(&before_commit, &key(1)), Some(b"base".as_slice()));
    assert_eq!(value_of(&before_commit, &key(10)), None);
    reader.rollback().await?;

    writer.commit().await?;
    let mut after = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    let committed = after.scan(b"k00", b"k11", 0).await?;
    assert_eq!(value_of(&committed, &key(1)), Some(b"one".as_slice()));
    assert_eq!(value_of(&committed, &key(6)), Some(b"overlay".as_slice()));
    assert_eq!(value_of(&committed, &key(8)), None);
    assert_eq!(value_of(&committed, &key(10)), Some(b"ten".as_slice()));
    after.rollback().await?;
    Ok(())
  })
}

#[test]
fn read_committed_flushed_scan_keeps_statement_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed(&cluster).await?;
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut writer = begin(&cluster, cfg).await?;
    writer.put(&key(4), b"own")?;
    writer.delete(&key(2))?;
    writer.flush_chunk().await?;

    // A concurrent commit after the flush must be visible to the next
    // statement snapshot while the flushed keys stay visible too.
    let mut other = begin(&cluster, SqlTxnCfg::new().optimistic()).await?;
    other.put(&key(20), b"later")?;
    other.commit().await?;
    writer.begin_stmt_snapshot().await?;

    let scan = writer.scan(b"k00", b"k30", 0).await?;
    assert_eq!(value_of(&scan, &key(4)), Some(b"own".as_slice()));
    assert_eq!(value_of(&scan, &key(2)), None);
    assert_eq!(value_of(&scan, &key(20)), Some(b"later".as_slice()));

    let reverse = writer.scan_reverse(b"k00", b"k30", 0).await?;
    assert_eq!(value_of(&reverse, &key(4)), Some(b"own".as_slice()));
    assert_eq!(value_of(&reverse, &key(2)), None);
    assert_eq!(value_of(&reverse, &key(20)), Some(b"later".as_slice()));
    writer.commit().await?;
    Ok(())
  })
}

#[derive(Default)]
struct BufferLog {
  max_key: Cell<usize>,
  max_byte: Cell<usize>,
  call_cnt: Cell<usize>,
  scan_cnt: Cell<usize>,
  scan_reverse_cnt: Cell<usize>,
}

impl BufferLog {
  fn reset(&self) {
    self.max_key.set(0);
    self.max_byte.set(0);
    self.call_cnt.set(0);
    self.scan_cnt.set(0);
    self.scan_reverse_cnt.set(0);
  }
}

#[derive(Clone)]
struct RecordingClient {
  inner: MockTiKvClient,
  log: Rc<BufferLog>,
}

impl KvIdentity for RecordingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    let key_cnt = req.key_li.len();
    let value_li = self.inner.buffer_get(req).await?;
    let byte = value_li
      .iter()
      .filter_map(|value| value.as_ref().map(Vec::len))
      .sum::<usize>();
    self.log.max_key.set(self.log.max_key.get().max(key_cnt));
    self.log.max_byte.set(self.log.max_byte.get().max(byte));
    self
      .log
      .call_cnt
      .set(self.log.call_cnt.get().saturating_add(1));
    Ok(value_li)
  }
}

impl KvClient for RecordingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .log
      .scan_cnt
      .set(self.log.scan_cnt.get().saturating_add(1));
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .log
      .scan_reverse_cnt
      .set(self.log.scan_reverse_cnt.get().saturating_add(1));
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

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize, budget: TimeoutBudget) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn read_committed_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::ReadCommitted)
}

async fn begin_recording(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
  log: Rc<BufferLog>,
) -> Result<SqlTxn<RecordingClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      RecordingClient {
        inner: MockTiKvClient::new(cluster.clone(), codec),
        log,
      },
      cfg,
    )
    .await?,
  )
}

#[test]
fn flushed_scan_fetch_bounded_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let log = Rc::new(BufferLog::default());
    let mut writer = begin_recording(&cluster, read_committed_cfg(), Rc::clone(&log)).await?;
    let row_cnt = 2_500_usize;
    let value = vec![b'v'; 2_048];
    for index in 0..row_cnt {
      writer.put(format!("k{index:06}").as_bytes(), &value)?;
    }
    writer.flush_chunk().await?;
    assert!(writer.is_flushed());
    writer.begin_stmt_snapshot().await?;

    log.reset();
    let forward = writer.scan(b"k000000", b"k999999", 0).await?;
    assert_eq!(forward.len(), row_cnt);
    assert!(log.call_cnt.get() > 1, "flushed window scan must batch");
    assert!(
      log.max_key.get() <= 1_024,
      "flushed window exceeded key cap: {}",
      log.max_key.get()
    );
    assert!(
      log.max_byte.get() <= 1_500_000,
      "flushed window exceeded byte budget: {}",
      log.max_byte.get()
    );

    log.reset();
    let reverse = writer.scan_reverse(b"k000000", b"k999999", 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(
      reverse.first().map(|pair| pair.0.clone()),
      Some(b"k002499".to_vec())
    );
    assert!(log.call_cnt.get() > 1, "reverse flushed scan must batch");
    assert!(log.max_key.get() <= 1_024);
    assert!(log.max_byte.get() <= 1_500_000);
    writer.rollback().await?;
    Ok(())
  })
}

#[test]
fn limited_window_scan_stops_after_first_window_satisfies_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed(&cluster).await?;

    // Empty overlay fast path: LIMIT 1 issues exactly one scan RPC and stops.
    let log = Rc::new(BufferLog::default());
    let mut reader = begin_recording(&cluster, read_committed_cfg(), Rc::clone(&log)).await?;
    reader.begin_stmt_snapshot().await?;
    log.reset();
    let fwd = reader.scan(b"k00", b"k99", 1).await?;
    assert_eq!(key_li(&fwd), vec![key(0)]);
    assert_eq!(log.scan_cnt.get(), 1);
    let rev = reader.scan_reverse(b"k00", b"k99", 1).await?;
    assert_eq!(key_li(&rev), vec![key(9)]);
    assert_eq!(log.scan_reverse_cnt.get(), 1);
    reader.rollback().await?;

    // With flushed + local overlay spanning multiple windows, LIMIT 1 still
    // stops immediately after the first window fills `out`.
    let mut writer = begin_recording(&cluster, read_committed_cfg(), Rc::clone(&log)).await?;
    for index in 0..8 {
      writer.put(&key(index), b"flushed")?;
    }
    writer.flush_chunk().await?;
    writer.put(&key(0), b"local")?;
    writer.put(&key(9), b"local_tail")?;
    writer.begin_stmt_snapshot().await?;
    log.reset();
    let fwd = writer.scan(b"k00", b"k99", 1).await?;
    assert_eq!(key_li(&fwd), vec![key(0)]);
    assert_eq!(value_of(&fwd, &key(0)), Some(b"local".as_slice()));
    assert_eq!(log.scan_cnt.get(), 1);
    let rev = writer.scan_reverse(b"k00", b"k99", 1).await?;
    assert_eq!(key_li(&rev), vec![key(9)]);
    assert_eq!(value_of(&rev, &key(9)), Some(b"local_tail".as_slice()));
    assert_eq!(log.scan_reverse_cnt.get(), 1);
    writer.rollback().await?;
    Ok(())
  })
}
