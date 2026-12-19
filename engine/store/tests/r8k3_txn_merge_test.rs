//! Regression coverage for repeatable-read scans over a pipelined flush.
//!
//! The flushed write set is indexed in key order when a chunk is persisted, so
//! scanning merges snapshot, flushed and local writes by key without rescanning
//! and sorting the whole flushed range per window.

use std::{cell::Cell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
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

#[derive(Default)]
struct Stats {
  buffer_get_call: Cell<usize>,
  max_buffer_key: Cell<usize>,
  max_buffer_byte: Cell<usize>,
  scan_call: Cell<usize>,
  scan_reverse_call: Cell<usize>,
  conflict_scan: Cell<bool>,
  conflict_reverse: Cell<bool>,
}

impl Stats {
  fn reset(&self) {
    self.buffer_get_call.set(0);
    self.max_buffer_key.set(0);
    self.max_buffer_byte.set(0);
    self.scan_call.set(0);
    self.scan_reverse_call.set(0);
  }
}

#[derive(Clone)]
struct RecordingClient {
  inner: MockTiKvClient,
  stats: Rc<Stats>,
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
    self
      .stats
      .max_buffer_key
      .set(self.stats.max_buffer_key.get().max(key_cnt));
    self
      .stats
      .max_buffer_byte
      .set(self.stats.max_buffer_byte.get().max(byte));
    self
      .stats
      .buffer_get_call
      .set(self.stats.buffer_get_call.get().saturating_add(1));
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
      .stats
      .scan_call
      .set(self.stats.scan_call.get().saturating_add(1));
    if self.stats.conflict_scan.replace(false) {
      return Err(KvError::Conflict);
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .stats
      .scan_reverse_call
      .set(self.stats.scan_reverse_call.get().saturating_add(1));
    if self.stats.conflict_reverse.replace(false) {
      return Err(KvError::Conflict);
    }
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

fn key(index: usize) -> Vec<u8> {
  format!("k{index:05}").into_bytes()
}

fn value(index: usize) -> Vec<u8> {
  if index % 4 == 0 {
    vec![b'L'; 400]
  } else {
    vec![b's'; 8]
  }
}

async fn begin_recording(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
  stats: Rc<Stats>,
) -> Result<SqlTxn<RecordingClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      RecordingClient {
        inner: MockTiKvClient::new(cluster.clone(), codec),
        stats,
      },
      cfg,
    )
    .await?,
  )
}

async fn seed(cluster: &MockCluster, row_cnt: usize) -> TestResult {
  let codec = cluster.codec("anydb")?;
  let mut txn = SqlTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec),
    SqlTxnCfg::new().optimistic(),
  )
  .await?;
  for index in 0..row_cnt {
    txn.put(&key(index), b"base")?;
  }
  txn.commit().await?;
  Ok(())
}

fn apply_op(
  flushed: &mut SqlTxn<RecordingClient>,
  plain: &mut SqlTxn<RecordingClient>,
  index: usize,
) -> TestResult {
  let row_key = key(index);
  match index % 9 {
    0 => {
      flushed.delete(&row_key)?;
      plain.delete(&row_key)?;
    }
    3 => {
      // Same key written twice keeps the latest value.
      flushed.put(&row_key, b"earlier")?;
      flushed.put(&row_key, &value(index))?;
      plain.put(&row_key, b"earlier")?;
      plain.put(&row_key, &value(index))?;
    }
    _ => {
      let row_value = value(index);
      flushed.put(&row_key, &row_value)?;
      plain.put(&row_key, &row_value)?;
    }
  }
  Ok(())
}

#[test]
fn r8k3_repeatable_read_flushed_scan_matches_unflushed_and_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let row_cnt = 1_200;
    seed(&cluster, row_cnt).await?;
    let flushed_stats = Rc::new(Stats::default());
    let plain_stats = Rc::new(Stats::default());
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::RepeatableRead);
    let mut flushed = begin_recording(&cluster, cfg.clone(), Rc::clone(&flushed_stats)).await?;
    let mut plain = begin_recording(&cluster, cfg, Rc::clone(&plain_stats)).await?;
    for index in 0..row_cnt {
      apply_op(&mut flushed, &mut plain, index)?;
      if index % 32 == 31 {
        flushed.flush_chunk().await?;
      }
    }
    // A later chunk overwrites a key already persisted by an earlier chunk.
    flushed.put(&key(5), b"later")?;
    flushed.flush_chunk().await?;
    plain.put(&key(5), b"later")?;

    let begin = key(0);
    let end = format!("k{:05}", row_cnt + 1).into_bytes();
    let expected = plain.scan(&begin, &end, 0).await?;
    let expected_reverse = plain.scan_reverse(&begin, &end, 0).await?;

    flushed_stats.reset();
    let forward = flushed.scan(&begin, &end, 0).await?;
    assert_eq!(forward, expected);
    assert!(
      flushed_stats.buffer_get_call.get() > 1,
      "flushed values must be fetched in batches"
    );
    assert!(
      flushed_stats.max_buffer_key.get() <= 1_024,
      "flushed batch exceeded key cap: {}",
      flushed_stats.max_buffer_key.get()
    );
    assert!(
      flushed_stats.max_buffer_byte.get() <= 1_500_000,
      "flushed batch exceeded byte budget: {}",
      flushed_stats.max_buffer_byte.get()
    );
    assert!(
      flushed_stats.scan_call.get() <= 16,
      "snapshot scan rounds grew with flushed key count: {}",
      flushed_stats.scan_call.get()
    );

    flushed_stats.reset();
    let reverse = flushed.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse, expected_reverse);
    assert!(flushed_stats.max_buffer_key.get() <= 1_024);
    assert!(flushed_stats.max_buffer_byte.get() <= 1_500_000);
    assert!(flushed_stats.scan_reverse_call.get() <= 16);

    let limited = flushed.scan(&begin, &end, 37).await?;
    assert_eq!(
      limited,
      expected.iter().take(37).cloned().collect::<Vec<Pair>>()
    );
    let limited_reverse = flushed.scan_reverse(&begin, &end, 37).await?;
    assert_eq!(
      limited_reverse,
      expected_reverse
        .iter()
        .take(37)
        .cloned()
        .collect::<Vec<Pair>>()
    );

    // A narrow cold/hot subrange locates the flushed keys once instead of
    // walking the full flushed range.
    let sub_begin = key(300);
    let sub_end = key(360);
    flushed_stats.reset();
    let hot = flushed.scan(&sub_begin, &sub_end, 0).await?;
    assert_eq!(hot, plain.scan(&sub_begin, &sub_end, 0).await?);
    assert!(
      flushed_stats.max_buffer_key.get() <= 64,
      "subrange fetched unrelated flushed keys: {}",
      flushed_stats.max_buffer_key.get()
    );
    assert!(flushed_stats.scan_call.get() <= 4);
    let hot_reverse = flushed.scan_reverse(&sub_begin, &sub_end, 0).await?;
    assert_eq!(
      hot_reverse,
      plain.scan_reverse(&sub_begin, &sub_end, 0).await?
    );

    flushed.rollback().await?;
    plain.rollback().await?;
    Ok(())
  })
}

#[test]
fn r8k3_savepoint_and_read_committed_retry_merge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed(&cluster, 40).await?;
    let stats = Rc::new(Stats::default());
    let cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::RepeatableRead);
    let mut writer = begin_recording(&cluster, cfg, Rc::clone(&stats)).await?;
    for index in 0..10 {
      writer.put(&key(index), b"flushed")?;
    }
    writer.savepoint("r8k3")?;
    writer.put(&key(3), b"rolled-back")?;
    writer.delete(&key(4))?;
    writer.put(b"k00099", b"temp")?;
    writer.rollback_to_savepoint("r8k3").await?;
    writer.release_savepoint("r8k3")?;
    writer.flush_chunk().await?;
    let scan = writer.scan(&key(0), &key(40), 0).await?;
    assert_eq!(scan.len(), 40);
    assert_eq!(
      scan
        .iter()
        .find(|(k, _)| k.as_slice() == key(3))
        .map(|(_, v)| v.as_slice()),
      Some(b"flushed".as_slice())
    );
    assert_eq!(
      scan
        .iter()
        .find(|(k, _)| k.as_slice() == key(4))
        .map(|(_, v)| v.as_slice()),
      Some(b"flushed".as_slice())
    );
    assert!(!scan.iter().any(|(k, _)| k.as_slice() == b"k00099"));
    writer.rollback().await?;

    let rc_cfg = SqlTxnCfg::new()
      .optimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut rc = begin_recording(&cluster, rc_cfg, Rc::clone(&stats)).await?;
    for index in 10..20 {
      rc.put(&key(index), b"own")?;
    }
    rc.flush_chunk().await?;
    rc.begin_stmt_snapshot().await?;
    stats.conflict_scan.set(true);
    stats.reset();
    let forward = rc.scan(&key(0), &key(40), 0).await?;
    assert_eq!(forward.len(), 40);
    assert_eq!(
      forward
        .iter()
        .find(|(k, _)| k.as_slice() == key(12))
        .map(|(_, v)| v.as_slice()),
      Some(b"own".as_slice())
    );
    assert!(stats.scan_call.get() >= 2, "conflict must retry the scan");
    stats.conflict_reverse.set(true);
    stats.reset();
    let reverse = rc.scan_reverse(&key(0), &key(40), 0).await?;
    assert_eq!(reverse.len(), 40);
    assert_eq!(
      reverse.first().map(|(k, _)| k.as_slice()),
      Some(key(39).as_slice())
    );
    assert!(stats.scan_reverse_call.get() >= 2);
    rc.rollback().await?;
    Ok(())
  })
}
