//! Read-committed byte-window regressions over a pipelined flush.
//!
//! A small leading row must not amplify later windows past the 1 MiB batch
//! target, and one oversized row keeps its own progress semantics.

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

const WINDOW_BYTE: usize = 1 << 20;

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

async fn begin_recording(
  cluster: &MockCluster,
  stats: Rc<Stats>,
) -> Result<SqlTxn<RecordingClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let cfg = SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::ReadCommitted);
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

fn mixed_value(index: usize) -> Vec<u8> {
  if (8..712).contains(&index) {
    vec![b'L'; 2_048]
  } else {
    vec![b's'; 8]
  }
}

#[test]
fn r8k3a_mixed_width_read_committed_window_bytes_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let stats = Rc::new(Stats::default());
    let mut writer = begin_recording(&cluster, Rc::clone(&stats)).await?;
    let row_cnt = 720_usize;
    let value_li: Vec<Vec<u8>> = (0..row_cnt).map(mixed_value).collect();
    for (index, value) in value_li.iter().enumerate() {
      writer.put(&key(index), value)?;
    }
    writer.flush_chunk().await?;
    assert!(writer.is_flushed());
    writer.begin_stmt_snapshot().await?;

    let begin = key(0);
    let end = key(row_cnt);

    stats.reset();
    let forward = writer.scan(&begin, &end, 0).await?;
    assert_eq!(forward.len(), row_cnt);
    for (index, (row_key, row_value)) in forward.iter().enumerate() {
      assert_eq!(row_key.as_slice(), key(index).as_slice());
      assert_eq!(row_value, &value_li[index]);
    }
    assert!(
      stats.buffer_get_call.get() > 1,
      "mixed flushed scan must batch"
    );
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "forward batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    stats.reset();
    let reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[0].0, key(row_cnt - 1));
    assert_eq!(reverse[row_cnt - 1].0, key(0));
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "reverse batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    stats.conflict_scan.set(true);
    stats.reset();
    let retried = writer.scan(&begin, &end, 0).await?;
    assert_eq!(retried, forward);
    assert!(stats.scan_call.get() >= 2, "conflict must retry the scan");
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "retried forward batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    stats.conflict_reverse.set(true);
    stats.reset();
    let retried_reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(retried_reverse, reverse);
    assert!(
      stats.scan_reverse_call.get() >= 2,
      "conflict must retry the reverse scan"
    );
    assert!(
      stats.max_buffer_byte.get() <= WINDOW_BYTE,
      "retried reverse batch exceeded 1 MiB: {}",
      stats.max_buffer_byte.get()
    );

    writer.rollback().await?;
    Ok(())
  })
}

#[test]
fn r8k3a_single_oversized_row_window_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let stats = Rc::new(Stats::default());
    let mut writer = begin_recording(&cluster, Rc::clone(&stats)).await?;
    let oversized = vec![b'X'; WINDOW_BYTE + 1_024];
    let row_cnt = 64_usize;
    writer.put(&key(0), &oversized)?;
    for index in 1..row_cnt {
      writer.put(&key(index), b"small")?;
    }
    writer.flush_chunk().await?;
    writer.begin_stmt_snapshot().await?;

    let begin = key(0);
    let end = key(row_cnt);

    stats.reset();
    let forward = writer.scan(&begin, &end, 0).await?;
    assert_eq!(forward.len(), row_cnt);
    assert_eq!(forward[0].1, oversized);
    assert_eq!(forward[row_cnt - 1].1, b"small");
    assert!(
      stats.max_buffer_byte.get() <= oversized.len(),
      "oversized row shared a batch with another value: {}",
      stats.max_buffer_byte.get()
    );

    stats.reset();
    let reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[row_cnt - 1].1, oversized);
    assert_eq!(reverse[0].1, b"small");
    assert!(
      stats.max_buffer_byte.get() <= oversized.len(),
      "reverse oversized row shared a batch with another value: {}",
      stats.max_buffer_byte.get()
    );

    writer.rollback().await?;
    Ok(())
  })
}
