//! Range scans over a transaction that already flushed a pipelined chunk.
//!
//! A flushed chunk lives in KV at the transaction start timestamp, so the scan
//! merges those keys with the statement snapshot and the local overlay instead
//! of refusing the read.

use std::{cell::Cell, error, rc::Rc};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, DeadlineMs, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;
type Pair = (Vec<u8>, Vec<u8>);

async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  Ok(SqlTxn::begin(store, cfg).await?)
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

async fn seed(cluster: &MockKvCluster) -> TestResult {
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
    let cluster = MockKvCluster::new();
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
    let cluster = MockKvCluster::new();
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
  scan_cnt: Cell<usize>,
  scan_reverse_cnt: Cell<usize>,
}

impl BufferLog {
  fn reset(&self) {
    self.scan_cnt.set(0);
    self.scan_reverse_cnt.set(0);
  }
}

#[derive(Clone)]
struct RecordingStore {
  inner: ScopedMemKvStore,
  log: Rc<BufferLog>,
}

struct RecordingTxn {
  inner: ScopedMemKvTxn,
  log: Rc<BufferLog>,
}

impl KvTxn for RecordingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if range.reverse {
      self
        .log
        .scan_reverse_cnt
        .set(self.log.scan_reverse_cnt.get().saturating_add(1));
    } else {
      self
        .log
        .scan_cnt
        .set(self.log.scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.reverse {
      self
        .log
        .scan_reverse_cnt
        .set(self.log.scan_reverse_cnt.get().saturating_add(1));
    } else {
      self
        .log
        .scan_cnt
        .set(self.log.scan_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }
  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }
  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit_fenced(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for RecordingStore {
  type Txn = RecordingTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }
  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }
  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.reverse {
      self
        .log
        .scan_reverse_cnt
        .set(self.log.scan_reverse_cnt.get().saturating_add(1));
    } else {
      self
        .log
        .scan_cnt
        .set(self.log.scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(range, read_ts, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.reverse {
      self
        .log
        .scan_reverse_cnt
        .set(self.log.scan_reverse_cnt.get().saturating_add(1));
    } else {
      self
        .log
        .scan_cnt
        .set(self.log.scan_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }
  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }
  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }
  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }
  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(RecordingTxn {
      inner: self.inner.begin(deadline).await?,
      log: Rc::clone(&self.log),
    })
  }
}

fn read_committed_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::ReadCommitted)
}

async fn begin_recording(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
  log: Rc<BufferLog>,
) -> Result<SqlTxn<RecordingStore>, Box<dyn error::Error>> {
  Ok(
    SqlTxn::begin(
      RecordingStore {
        inner: cluster.scoped_by_name("anydb")?,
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
    let cluster = MockKvCluster::new();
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

    log.reset();
    let reverse = writer.scan_reverse(b"k000000", b"k999999", 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(
      reverse.first().map(|pair| pair.0.clone()),
      Some(b"k002499".to_vec())
    );
    writer.rollback().await?;
    Ok(())
  })
}

#[test]
fn limited_window_scan_stops_after_first_window_satisfies_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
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
