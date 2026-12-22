//! Scripted client that counts node lease reads issued by quota reservation.

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_catalog::node_lease_prefix;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem,
};
use hlc_clock::HlcTs;

/// Node lease reads observed through [`RecordingClient`].
#[derive(Clone, Default)]
pub struct LeaseReadStat {
  node_key_cnt: Rc<Cell<u64>>,
  node_batch_cnt: Rc<Cell<u64>>,
  get_call_cnt: Rc<Cell<u64>>,
  scan_call_cnt: Rc<Cell<u64>>,
  round_cnt: Rc<Cell<u64>>,
}

impl LeaseReadStat {
  fn record_get(&self, key_li: &[&[u8]]) {
    self
      .get_call_cnt
      .set(self.get_call_cnt.get().saturating_add(1));
    let prefix = node_lease_prefix();
    let count = key_li.iter().filter(|key| key.starts_with(&prefix)).count();
    if count == 0 {
      return;
    }
    self
      .node_key_cnt
      .set(self.node_key_cnt.get().saturating_add(count as u64));
    self
      .node_batch_cnt
      .set(self.node_batch_cnt.get().saturating_add(1));
  }

  fn record_scan(&self, start: &[u8], pair_cnt: usize) {
    self
      .scan_call_cnt
      .set(self.scan_call_cnt.get().saturating_add(1));
    if !start.starts_with(&node_lease_prefix()) {
      return;
    }
    self
      .node_key_cnt
      .set(self.node_key_cnt.get().saturating_add(pair_cnt as u64));
    self
      .node_batch_cnt
      .set(self.node_batch_cnt.get().saturating_add(1));
  }
}

/// Transaction wrapper recording node-lease point reads and prefix scans.
pub struct RecordingTxn {
  inner: ScopedMemKvTxn,
  stat: LeaseReadStat,
}

impl KvTxn for RecordingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    self.stat.record_get(&[key]);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.stat.record_get(key_li);
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    let pair_li = self.inner.scan(range, deadline).await?;
    self.stat.record_scan(&range.start, pair_li.len());
    Ok(pair_li)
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
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

/// Mock store that records how reservation reads the node lease table.
#[derive(Clone)]
pub struct RecordingClient {
  inner: ScopedMemKvStore,
  stat: LeaseReadStat,
}

impl RecordingClient {
  /// Wraps one mock cluster and keyspace.
  pub fn new(cluster: &MockKvCluster, keyspace: &str) -> KvResult<Self> {
    Ok(Self {
      inner: cluster.scoped_by_name(keyspace)?,
      stat: LeaseReadStat::default(),
    })
  }

  /// Total point/batch `get` calls recorded since creation.
  pub fn get_call_cnt(&self) -> u64 {
    self.stat.get_call_cnt.get()
  }

  /// Total range `scan` calls recorded since creation.
  pub fn scan_call_cnt(&self) -> u64 {
    self.stat.scan_call_cnt.get()
  }

  /// Node lease keys read since the last reset.
  pub fn node_lease_read_cnt(&self) -> u64 {
    self.stat.node_key_cnt.get()
  }

  /// Backend requests that carried node lease keys since the last reset.
  pub fn node_lease_batch_cnt(&self) -> u64 {
    self.stat.node_batch_cnt.get()
  }

  /// Reservation rounds started since the last reset.
  pub fn lease_round_cnt(&self) -> u64 {
    self.stat.round_cnt.get()
  }

  /// Clears every recorded counter.
  pub fn reset_lease_read_cnt(&self) {
    self.stat.node_key_cnt.set(0);
    self.stat.node_batch_cnt.set(0);
    self.stat.round_cnt.set(0);
  }
}

impl KvStore for RecordingClient {
  type Txn = RecordingTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.stat.record_get(&[key]);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.stat.record_get(key_li);
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    let pair_li = self.inner.scan(range, read_ts, deadline).await?;
    self.stat.record_scan(&range.start, pair_li.len());
    Ok(pair_li)
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<Instant>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    self
      .stat
      .round_cnt
      .set(self.stat.round_cnt.get().saturating_add(1));
    Ok(RecordingTxn {
      inner: self.inner.begin(deadline).await?,
      stat: self.stat.clone(),
    })
  }
}
