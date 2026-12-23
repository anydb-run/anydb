//! Regression coverage for repeatable-read scans over a pipelined flush.
//!
//! The flushed write set is indexed in key order when a chunk is persisted, so
//! scanning merges snapshot, flushed and local writes by key without rescanning
//! and sorting the whole flushed range per window.

use std::{cell::Cell, error, rc::Rc};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;
type Pair = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct Stats {
  scan_call: Cell<usize>,
  scan_reverse_call: Cell<usize>,
  conflict_scan: Cell<bool>,
  conflict_reverse: Cell<bool>,
}

impl Stats {
  fn reset(&self) {
    self.scan_call.set(0);
    self.scan_reverse_call.set(0);
  }
}

#[derive(Clone)]
struct RecordingStore {
  inner: ScopedMemKvStore,
  stats: Rc<Stats>,
}

struct RecordingTxn {
  inner: ScopedMemKvTxn,
  stats: Rc<Stats>,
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
        .stats
        .scan_reverse_call
        .set(self.stats.scan_reverse_call.get().saturating_add(1));
      if self.stats.conflict_reverse.replace(false) {
        return Err(KvErr::Conflict);
      }
    } else {
      self
        .stats
        .scan_call
        .set(self.stats.scan_call.get().saturating_add(1));
      if self.stats.conflict_scan.replace(false) {
        return Err(KvErr::Conflict);
      }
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
        .stats
        .scan_reverse_call
        .set(self.stats.scan_reverse_call.get().saturating_add(1));
      if self.stats.conflict_reverse.replace(false) {
        return Err(KvErr::Conflict);
      }
    } else {
      self
        .stats
        .scan_call
        .set(self.stats.scan_call.get().saturating_add(1));
      if self.stats.conflict_scan.replace(false) {
        return Err(KvErr::Conflict);
      }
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
        .stats
        .scan_reverse_call
        .set(self.stats.scan_reverse_call.get().saturating_add(1));
      if self.stats.conflict_reverse.replace(false) {
        return Err(KvErr::Conflict);
      }
    } else {
      self
        .stats
        .scan_call
        .set(self.stats.scan_call.get().saturating_add(1));
      if self.stats.conflict_scan.replace(false) {
        return Err(KvErr::Conflict);
      }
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
        .stats
        .scan_reverse_call
        .set(self.stats.scan_reverse_call.get().saturating_add(1));
      if self.stats.conflict_reverse.replace(false) {
        return Err(KvErr::Conflict);
      }
    } else {
      self
        .stats
        .scan_call
        .set(self.stats.scan_call.get().saturating_add(1));
      if self.stats.conflict_scan.replace(false) {
        return Err(KvErr::Conflict);
      }
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }
  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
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
      stats: Rc::clone(&self.stats),
    })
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
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
  stats: Rc<Stats>,
) -> Result<SqlTxn<RecordingStore>, Box<dyn error::Error>> {
  Ok(
    SqlTxn::begin(
      RecordingStore {
        inner: cluster.scoped_by_name("anydb")?,
        stats,
      },
      cfg,
    )
    .await?,
  )
}

async fn seed(cluster: &MockKvCluster, row_cnt: usize) -> TestResult {
  let mut txn = SqlTxn::begin(
    cluster.scoped_by_name("anydb")?,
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
  flushed: &mut SqlTxn<RecordingStore>,
  plain: &mut SqlTxn<RecordingStore>,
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
    let cluster = MockKvCluster::new();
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
      flushed_stats.scan_call.get() <= 16,
      "snapshot scan rounds grew with flushed key count: {}",
      flushed_stats.scan_call.get()
    );

    flushed_stats.reset();
    let reverse = flushed.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse, expected_reverse);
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
    let cluster = MockKvCluster::new();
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
