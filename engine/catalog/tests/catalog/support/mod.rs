//! Shared `KvStore`/`KvTxn` test cluster harness for `tests/catalog/`.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  rc::Rc,
};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

struct ControlState {
  offset_ms: Cell<u64>,
  begin_cnt: Cell<usize>,
  get_cnt: Cell<usize>,
  scan_cnt: Cell<usize>,
  commit_cnt: Cell<usize>,
  scan_limit_li: RefCell<Vec<usize>>,
  injected_commit_err: RefCell<Option<KvErr>>,
  ts_map: RefCell<BTreeMap<HlcTs, HlcTs>>,
}

impl Default for ControlState {
  fn default() -> Self {
    Self {
      offset_ms: Cell::new(0),
      begin_cnt: Cell::new(0),
      get_cnt: Cell::new(0),
      scan_cnt: Cell::new(0),
      commit_cnt: Cell::new(0),
      scan_limit_li: RefCell::new(Vec::new()),
      injected_commit_err: RefCell::new(None),
      ts_map: RefCell::new(BTreeMap::new()),
    }
  }
}

/// Instrumented [`MockKvCluster`] wrapper tracking store RPC counts, clocks, and fault injection.
#[derive(Clone)]
pub struct TestCluster {
  inner: MockKvCluster,
  ctrl: Rc<ControlState>,
}

impl TestCluster {
  /// Builds an empty test cluster on the default `"anydb"` keyspace.
  pub fn new() -> Self {
    Self {
      inner: MockKvCluster::new(),
      ctrl: Rc::new(ControlState::default()),
    }
  }

  /// Opens an instrumented [`TestStore`] handle bound to `"anydb"`.
  pub fn store(&self) -> KvResult<TestStore> {
    Ok(TestStore {
      inner: self.inner.scoped_by_name("anydb")?,
      ctrl: Rc::clone(&self.ctrl),
    })
  }

  /// Advances the synthetic physical millisecond clock seen by new transactions.
  pub fn advance_physical_ms(&self, delta_ms: u64) {
    self
      .ctrl
      .offset_ms
      .set(self.ctrl.offset_ms.get().saturating_add(delta_ms));
  }

  /// Resets all RPC counters and recorded scan limits.
  pub fn reset_counts(&self) {
    self.ctrl.begin_cnt.set(0);
    self.ctrl.get_cnt.set(0);
    self.ctrl.scan_cnt.set(0);
    self.ctrl.commit_cnt.set(0);
    self.ctrl.scan_limit_li.borrow_mut().clear();
  }

  /// Number of `begin` calls observed since creation or the last reset.
  pub fn begin_cnt(&self) -> usize {
    self.ctrl.begin_cnt.get()
  }

  /// Number of `get` / `batch_get` calls observed since creation or the last reset.
  pub fn get_cnt(&self) -> usize {
    self.ctrl.get_cnt.get()
  }

  /// Number of `scan` calls observed since creation or the last reset.
  pub fn scan_call_cnt(&self) -> usize {
    self.ctrl.scan_cnt.get()
  }

  /// Number of `commit` calls observed since creation or the last reset.
  pub fn commit_cnt(&self) -> usize {
    self.ctrl.commit_cnt.get()
  }

  /// Recorded `range.limit` arguments from all `scan` calls.
  pub fn scan_limit_li(&self) -> Vec<usize> {
    self.ctrl.scan_limit_li.borrow().clone()
  }

  /// Arms a one-shot error returned on the next `commit` call.
  pub fn inject_commit_error(&self, err: KvErr) {
    *self.ctrl.injected_commit_err.borrow_mut() = Some(err);
  }
}

/// Instrumented [`ScopedMemKvStore`] implementing [`KvStore`].
#[derive(Clone)]
pub struct TestStore {
  inner: ScopedMemKvStore,
  ctrl: Rc<ControlState>,
}

impl TestStore {
  fn shift_ts(&self, raw: HlcTs) -> HlcTs {
    let shifted = HlcTs::new(
      raw.physical_ms.saturating_add(self.ctrl.offset_ms.get()),
      raw.logical,
    );
    self.ctrl.ts_map.borrow_mut().insert(shifted, raw);
    shifted
  }

  fn unshift_ts(&self, read_ts: Option<HlcTs>) -> Option<HlcTs> {
    read_ts.map(|ts| {
      self
        .ctrl
        .ts_map
        .borrow()
        .get(&ts)
        .copied()
        .unwrap_or(ts)
    })
  }
}

/// Instrumented transaction returned by [`TestStore::begin`].
pub struct TestTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  offset_ms: u64,
  ctrl: Rc<ControlState>,
}

impl KvTxn for TestTxn {
  fn start_ts(&self) -> HlcTs {
    let raw = self.inner.start_ts();
    let shifted = HlcTs::new(raw.physical_ms.saturating_add(self.offset_ms), raw.logical);
    self.ctrl.ts_map.borrow_mut().insert(shifted, raw);
    shifted
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.ctrl.get_cnt.set(self.ctrl.get_cnt.get() + 1);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.ctrl.get_cnt.set(self.ctrl.get_cnt.get() + 1);
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.ctrl.scan_cnt.set(self.ctrl.scan_cnt.get() + 1);
    self.ctrl.scan_limit_li.borrow_mut().push(range.limit);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ctrl.scan_cnt.set(self.ctrl.scan_cnt.get() + 1);
    self.ctrl.scan_limit_li.borrow_mut().push(range.limit);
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
    self.ctrl.commit_cnt.set(self.ctrl.commit_cnt.get() + 1);
    let injected = self.ctrl.injected_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    let mut res = self.inner.commit(deadline).await?;
    let raw = res.commit_ts;
    let shifted = HlcTs::new(raw.physical_ms.saturating_add(self.offset_ms), raw.logical);
    self.ctrl.ts_map.borrow_mut().insert(shifted, raw);
    res.commit_ts = shifted;
    Ok(res)
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.ctrl.commit_cnt.set(self.ctrl.commit_cnt.get() + 1);
    let injected = self.ctrl.injected_commit_err.borrow_mut().take();
    if let Some(err) = injected {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    let mut res = self.inner.commit_fenced(fence_li, deadline).await?;
    let raw = res.commit_ts;
    let shifted = HlcTs::new(raw.physical_ms.saturating_add(self.offset_ms), raw.logical);
    self.ctrl.ts_map.borrow_mut().insert(shifted, raw);
    res.commit_ts = shifted;
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for TestStore {
  type Txn = TestTxn;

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
    self.ctrl.get_cnt.set(self.ctrl.get_cnt.get() + 1);
    self
      .inner
      .get(key, self.unshift_ts(read_ts), deadline)
      .await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.ctrl.get_cnt.set(self.ctrl.get_cnt.get() + 1);
    self
      .inner
      .get_versioned(key, self.unshift_ts(read_ts), deadline)
      .await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.ctrl.get_cnt.set(self.ctrl.get_cnt.get() + 1);
    self
      .inner
      .batch_get(key_li, self.unshift_ts(read_ts), deadline)
      .await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.ctrl.scan_cnt.set(self.ctrl.scan_cnt.get() + 1);
    self.ctrl.scan_limit_li.borrow_mut().push(range.limit);
    self
      .inner
      .scan(range, self.unshift_ts(read_ts), deadline)
      .await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ctrl.scan_cnt.set(self.ctrl.scan_cnt.get() + 1);
    self.ctrl.scan_limit_li.borrow_mut().push(range.limit);
    self
      .inner
      .scan_into(range, self.unshift_ts(read_ts), out, deadline)
      .await
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self.inner.write_batch(item_li, deadline).await?;
    Ok(self.shift_ts(ts))
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let ts = self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await?;
    Ok(self.shift_ts(ts))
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
    self.ctrl.begin_cnt.set(self.ctrl.begin_cnt.get() + 1);
    let inner = self.inner.begin(deadline).await?;
    Ok(TestTxn {
      inner,
      offset_ms: self.ctrl.offset_ms.get(),
      ctrl: Rc::clone(&self.ctrl),
    })
  }
}
