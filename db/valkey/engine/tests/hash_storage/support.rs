//! Transaction-level byte counters used by the hash storage tests.
use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};

#[derive(Default)]
pub(super) struct TxnStats {
  read_byte: Cell<u64>,
  write_byte: Cell<u64>,
  get_cnt: Cell<u64>,
  put_cnt: Cell<u64>,
  delete_cnt: Cell<u64>,
  scan_cnt: Cell<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Metrics {
  pub(super) read_byte: u64,
  pub(super) write_byte: u64,
  pub(super) get_cnt: u64,
  pub(super) put_cnt: u64,
  pub(super) delete_cnt: u64,
  pub(super) scan_cnt: u64,
}

impl TxnStats {
  pub(super) fn reset(&self) {
    self.read_byte.set(0);
    self.write_byte.set(0);
    self.get_cnt.set(0);
    self.put_cnt.set(0);
    self.delete_cnt.set(0);
    self.scan_cnt.set(0);
  }

  pub(super) fn metrics(&self) -> Metrics {
    Metrics {
      read_byte: self.read_byte.get(),
      write_byte: self.write_byte.get(),
      get_cnt: self.get_cnt.get(),
      put_cnt: self.put_cnt.get(),
      delete_cnt: self.delete_cnt.get(),
      scan_cnt: self.scan_cnt.get(),
    }
  }

  fn add(cell: &Cell<u64>, byte: u64) {
    cell.set(cell.get().saturating_add(byte));
  }
}

pub(super) struct CountingStore {
  inner: MemKvStore,
  stats: Rc<TxnStats>,
  yield_reads: bool,
  scan_max_byte: Option<usize>,
}

impl CountingStore {
  pub(super) fn new(stats: Rc<TxnStats>) -> Self {
    Self {
      inner: MemKvStore::new(),
      stats,
      yield_reads: false,
      scan_max_byte: None,
    }
  }

  pub(super) fn yielding(stats: Rc<TxnStats>) -> Self {
    Self {
      yield_reads: true,
      ..Self::new(stats)
    }
  }

  pub(super) fn with_scan_max_byte(mut self, max_byte: usize) -> Self {
    self.scan_max_byte = Some(max_byte);
    self
  }
}

pub(super) struct CountingTxn {
  inner: MemKvTxn,
  stats: Rc<TxnStats>,
  yield_reads: bool,
  scan_max_byte: Option<usize>,
}

impl KvStore for CountingStore {
  type Txn = CountingTxn;

  fn epoch(&self) -> Epoch {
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
    if self.yield_reads {
      hio::yield_now().await;
    }
    let res = self.inner.get(key, read_ts, deadline).await?;
    if let Some(val) = &res {
      TxnStats::add(&self.stats.read_byte, val.len() as u64);
    }
    TxnStats::add(&self.stats.get_cnt, 1);
    Ok(res)
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    let res = self.inner.get_versioned(key, read_ts, deadline).await?;
    if let Some(ver_val) = &res {
      TxnStats::add(&self.stats.read_byte, ver_val.val.len() as u64);
    }
    TxnStats::add(&self.stats.get_cnt, 1);
    Ok(res)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    let res = self.inner.batch_get(key_li, read_ts, deadline).await?;
    for val in res.iter().flatten() {
      TxnStats::add(&self.stats.read_byte, val.len() as u64);
    }
    TxnStats::add(&self.stats.get_cnt, key_li.len() as u64);
    Ok(res)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    if let Some(max_byte) = self.scan_max_byte {
      out.set_max_byte(max_byte);
    }
    let res = self.inner.scan_into(range, read_ts, out, deadline).await?;
    let bytes = out.iter().map(|(_, val)| val.len() as u64).sum::<u64>();
    TxnStats::add(&self.stats.read_byte, bytes);
    TxnStats::add(&self.stats.scan_cnt, 1);
    Ok(res)
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => {
          TxnStats::add(&self.stats.write_byte, val.len() as u64);
          TxnStats::add(&self.stats.put_cnt, 1);
        }
        WriteOp::Delete => {
          TxnStats::add(&self.stats.delete_cnt, 1);
        }
      }
    }
    Ok(ts)
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let deleted = self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await?;
    TxnStats::add(&self.stats.delete_cnt, deleted);
    Ok(deleted)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      stats: Rc::clone(&self.stats),
      yield_reads: self.yield_reads,
      scan_max_byte: self.scan_max_byte,
    })
  }
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    let res = self.inner.get(key, deadline).await?;
    if let Some(val) = &res {
      TxnStats::add(&self.stats.read_byte, val.len() as u64);
    }
    TxnStats::add(&self.stats.get_cnt, 1);
    Ok(res)
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    let res = self.inner.batch_get(key_li, deadline).await?;
    for val in res.iter().flatten() {
      TxnStats::add(&self.stats.read_byte, val.len() as u64);
    }
    TxnStats::add(&self.stats.get_cnt, key_li.len() as u64);
    Ok(res)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if self.yield_reads {
      hio::yield_now().await;
    }
    if let Some(max_byte) = self.scan_max_byte {
      out.set_max_byte(max_byte);
    }
    let res = self.inner.scan_into(range, out, deadline).await?;
    let bytes = out.iter().map(|(_, val)| val.len() as u64).sum::<u64>();
    TxnStats::add(&self.stats.read_byte, bytes);
    TxnStats::add(&self.stats.scan_cnt, 1);
    Ok(res)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    let len = val.len() as u64;
    let res = self.inner.put(key, val);
    if res.is_ok() {
      TxnStats::add(&self.stats.write_byte, len);
      TxnStats::add(&self.stats.put_cnt, 1);
    }
    res
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let len = val.len() as u64;
    let res = self.inner.put_cond(key, val, cond);
    if res.is_ok() {
      TxnStats::add(&self.stats.write_byte, len);
      TxnStats::add(&self.stats.put_cnt, 1);
    }
    res
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    let res = self.inner.delete(key);
    if res.is_ok() {
      TxnStats::add(&self.stats.delete_cnt, 1);
    }
    res
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    let res = self.inner.delete_cond(key, cond);
    if res.is_ok() {
      TxnStats::add(&self.stats.delete_cnt, 1);
    }
    res
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
