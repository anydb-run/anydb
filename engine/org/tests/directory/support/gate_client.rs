//! KV wrapper that parks reads until the test opens a gate.

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem,
};
use hio_sync::Notify;
use hlc_clock::HlcTs;

/// One-shot read gate shared by the client and its test.
pub struct ReadGate {
  armed: Cell<bool>,
  /// Signal fired when the armed read parks.
  pub entered: Notify,
  /// Signal that releases the parked read.
  pub opened: Notify,
}

impl ReadGate {
  /// Creates a disarmed gate.
  pub fn new() -> Rc<Self> {
    Rc::new(Self {
      armed: Cell::new(false),
      entered: Notify::new(),
      opened: Notify::new(),
    })
  }

  /// Arms the gate so every read waits for one open broadcast.
  pub fn arm(&self) {
    self.armed.set(true);
  }

  /// Releases every read currently parked at the gate.
  pub fn open_all(&self) {
    self.opened.notify_waiter_li();
  }
}

async fn maybe_park(gate: &ReadGate) {
  if !gate.armed.get() {
    return;
  }
  gate.entered.notify_one();
  gate.opened.notified().await;
}

/// Transaction wrapper sharing [`ReadGate`].
pub struct GatedTxn {
  inner: ScopedMemKvTxn,
  gate: Rc<ReadGate>,
}

impl KvTxn for GatedTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    maybe_park(&self.gate).await;
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    maybe_park(&self.gate).await;
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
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

/// Mock store that can park its reads deterministically.
#[derive(Clone)]
pub struct GatedClient {
  inner: ScopedMemKvStore,
  gate: Rc<ReadGate>,
}

impl GatedClient {
  /// Wraps one mock cluster and keyspace with a read gate.
  pub fn new(cluster: &MockKvCluster, keyspace: &str, gate: Rc<ReadGate>) -> KvResult<Self> {
    Ok(Self {
      inner: cluster.scoped_by_name(keyspace)?,
      gate,
    })
  }
}

impl KvStore for GatedClient {
  type Txn = GatedTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    maybe_park(&self.gate).await;
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    maybe_park(&self.gate).await;
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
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
    Ok(GatedTxn {
      inner: self.inner.begin(deadline).await?,
      gate: Rc::clone(&self.gate),
    })
  }
}
