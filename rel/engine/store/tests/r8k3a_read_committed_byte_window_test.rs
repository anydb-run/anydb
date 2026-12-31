//! Read-committed byte-window regressions over a pipelined flush.
//!
//! A small leading row must not amplify later windows past the 1 MiB batch
//! target, and one oversized row keeps its own progress semantics.

use std::{cell::Cell, error, rc::Rc};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use anydb_tuple::push_record_prefix;
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct Stats {
  scan_call: Cell<usize>,
  scan_reverse_call: Cell<usize>,
  conflict_scan: Cell<bool>,
  conflict_scan_at: Cell<Option<usize>>,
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
  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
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
      if self.stats.conflict_scan.replace(false)
        || self.stats.conflict_scan_at.get() == Some(self.stats.scan_call.get())
      {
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
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }
  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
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

async fn begin_recording(
  cluster: &MockKvCluster,
  stats: Rc<Stats>,
) -> Result<SqlTxn<RecordingStore>, Box<dyn error::Error>> {
  let cfg = SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::ReadCommitted);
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

fn mixed_value(index: usize) -> Vec<u8> {
  if (8..712).contains(&index) {
    vec![b'L'; 2_048]
  } else {
    vec![b's'; 8]
  }
}

#[test]
fn read_committed_retry_discards_metering_of_partial_scan() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let stats = Rc::new(Stats::default());
    let row_key = |id: u64| {
      let mut key = Vec::new();
      push_record_prefix(&mut key, 4096);
      key.extend_from_slice(&id.to_be_bytes());
      key
    };
    let mut seed = begin_recording(&cluster, Rc::clone(&stats)).await?;
    let count = 1025;
    for id in 0..count {
      seed.put(&row_key(id), b"value")?;
    }
    seed.commit().await?;
    let mut reader = begin_recording(&cluster, Rc::clone(&stats)).await?;
    stats.reset();
    // Conflict only after the first storage page has already succeeded.
    stats.conflict_scan_at.set(Some(2));
    let page = reader
      .meter_reads()
      .scan(&row_key(0), &row_key(count), 0)
      .await?;
    assert!(stats.scan_call.get() >= 4);
    assert_eq!(u64::try_from(page.len())?, count);
    let usage = reader.commit().await?.usage;
    let row_byte = u64::try_from(row_key(0).len() + b"value".len())?;
    assert_eq!(
      (usage.read_row_cnt, usage.read_byte),
      (count, count * row_byte)
    );
    Ok(())
  }))
}

#[test]
fn r8k3a_mixed_width_read_committed_window_bytes_bounded() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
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

    stats.reset();
    let reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[0].0, key(row_cnt - 1));
    assert_eq!(reverse[row_cnt - 1].0, key(0));

    stats.conflict_scan.set(true);
    stats.reset();
    let retried = writer.scan(&begin, &end, 0).await?;
    assert_eq!(retried, forward);
    assert!(stats.scan_call.get() >= 2, "conflict must retry the scan");

    stats.conflict_reverse.set(true);
    stats.reset();
    let retried_reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(retried_reverse, reverse);
    assert!(
      stats.scan_reverse_call.get() >= 2,
      "conflict must retry the reverse scan"
    );

    writer.rollback().await?;
    Ok(())
  }))
}

#[test]
fn r8k3a_single_oversized_row_window_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let stats = Rc::new(Stats::default());
    let mut writer = begin_recording(&cluster, Rc::clone(&stats)).await?;
    let oversized = vec![b'X'; 1_049_600];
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

    stats.reset();
    let reverse = writer.scan_reverse(&begin, &end, 0).await?;
    assert_eq!(reverse.len(), row_cnt);
    assert_eq!(reverse[row_cnt - 1].1, oversized);
    assert_eq!(reverse[0].1, b"small");

    writer.rollback().await?;
    Ok(())
  }))
}
