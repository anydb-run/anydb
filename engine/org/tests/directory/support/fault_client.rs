//! Scripted `KvStore` wrapper with commit/scan counters, fault injection, and commit gate.

use core::{
  cell::{Cell, RefCell},
  mem::take,
};
use std::{rc::Rc, time::Instant};

use anydb_base::Tso;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  WriteCond, WriteItem,
};
use hio_sync::Notify;
use hlc_clock::HlcTs;

/// Shared fault, counter, and commit-gate state for [`FaultStore`].
#[derive(Clone, Default)]
pub struct FaultState {
  commit_cnt: Rc<Cell<u64>>,
  scan_cnt: Rc<Cell<u64>>,
  max_mutation: Rc<Cell<usize>>,
  commit_limit: Rc<Cell<Option<u64>>>,
  fail_at_commit: Rc<Cell<Option<u64>>>,
  fail_next_commit: Rc<RefCell<Option<KvErr>>>,
  fail_delete_key: Rc<RefCell<Option<Vec<u8>>>>,
  scan_ts_prefix: Rc<RefCell<Vec<u8>>>,
  scan_ts_li: Rc<RefCell<Vec<u64>>>,
  gate_armed: Rc<Cell<bool>>,
  gate_entered: Rc<Notify>,
  gate_opened: Rc<Notify>,
}

impl FaultState {
  /// Allocates fresh fault state.
  pub fn new() -> Self {
    Self::default()
  }

  /// Total commit attempts recorded so far.
  pub fn commit_cnt(&self) -> u64 {
    self.commit_cnt.get()
  }

  /// Largest single-transaction mutation count observed so far.
  pub fn max_mutation(&self) -> usize {
    self.max_mutation.get()
  }

  /// Resets commit, max-mutation, and one-shot fault counters.
  pub fn reset_stats(&self) {
    self.commit_cnt.set(0);
    self.max_mutation.set(0);
    self.fail_at_commit.set(None);
  }

  /// Total range scan calls recorded so far.
  pub fn scan_cnt(&self) -> u64 {
    self.scan_cnt.get()
  }

  /// Sets the maximum commit attempt count before failing with `KvErr::Unavailable`.
  pub fn set_commit_limit(&self, limit: Option<u64>) {
    self.commit_limit.set(limit);
  }

  /// Fails once when the commit counter reaches `target`.
  pub fn fail_at_commit(&self, target: Option<u64>) {
    self.fail_at_commit.set(target);
  }

  /// Injects a one-shot error returned by the next commit attempt.
  pub fn inject_next_commit_err(&self, err: KvErr) {
    *self.fail_next_commit.borrow_mut() = Some(err);
  }

  /// Injects a one-shot error when the next transaction deletes `key`.
  pub fn fail_on_delete_key(&self, key: Option<Vec<u8>>) {
    *self.fail_delete_key.borrow_mut() = key;
  }

  /// Records transaction timestamps observed on scans starting with `prefix`.
  pub fn track_scan_prefix(&self, prefix: Vec<u8>) {
    *self.scan_ts_prefix.borrow_mut() = prefix;
  }

  /// Returns recorded scan timestamps.
  pub fn take_scan_ts_li(&self) -> Vec<u64> {
    take(&mut *self.scan_ts_li.borrow_mut())
  }

  /// Arms the one-shot pre-commit gate.
  pub fn arm_commit_gate(&self) {
    self.gate_armed.set(true);
  }

  /// Waits until the armed commit gate parks.
  pub async fn wait_commit_gate(&self) {
    self.gate_entered.notified().await;
  }

  /// Releases the parked commit gate.
  pub fn open_commit_gate(&self) {
    self.gate_opened.notify_waiter_li();
  }

  fn record_scan_ts(&self, start: &[u8], ts: Option<HlcTs>) {
    let prefix = self.scan_ts_prefix.borrow();
    if !prefix.is_empty() && start.starts_with(&prefix) {
      let packed = ts
        .and_then(|hlc| Tso::compose(hlc.physical_ms, u64::from(hlc.logical)).ok())
        .map_or(0, Tso::get);
      self.scan_ts_li.borrow_mut().push(packed);
    }
  }
}

/// Transaction wrapper backed by [`ScopedMemKvTxn`].
pub struct FaultTxn {
  inner: ScopedMemKvTxn,
  state: FaultState,
  mutation_cnt: usize,
  deletes_watched_key: bool,
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    self
      .state
      .scan_cnt
      .set(self.state.scan_cnt.get().saturating_add(1));
    self
      .state
      .record_scan_ts(&range.start, Some(self.inner.start_ts()));
    self.inner.scan(range, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.mutation_cnt = self.mutation_cnt.saturating_add(1);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.mutation_cnt = self.mutation_cnt.saturating_add(1);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.mutation_cnt = self.mutation_cnt.saturating_add(1);
    if self
      .state
      .fail_delete_key
      .borrow()
      .as_ref()
      .is_some_and(|target| *target == key)
    {
      self.deletes_watched_key = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.mutation_cnt = self.mutation_cnt.saturating_add(1);
    if self
      .state
      .fail_delete_key
      .borrow()
      .as_ref()
      .is_some_and(|target| *target == key)
    {
      self.deletes_watched_key = true;
    }
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    if self.state.gate_armed.replace(false) {
      self.state.gate_entered.notify_one();
      self.state.gate_opened.notified().await;
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    if self.state.gate_armed.replace(false) {
      self.state.gate_entered.notify_one();
      self.state.gate_opened.notified().await;
    }
    let cnt = self.state.commit_cnt.get().saturating_add(1);
    self.state.commit_cnt.set(cnt);
    if self.mutation_cnt > self.state.max_mutation.get() {
      self.state.max_mutation.set(self.mutation_cnt);
    }
    if self.state.fail_at_commit.get() == Some(cnt) {
      self.state.fail_at_commit.set(None);
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable("injected fail_at_commit".into()));
    }
    if self
      .state
      .commit_limit
      .get()
      .is_some_and(|limit| cnt > limit)
    {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable("injected commit limit".into()));
    }
    if self.deletes_watched_key && self.state.fail_delete_key.borrow_mut().take().is_some() {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable("injected delete key failure".into()));
    }
    let next_err = self.state.fail_next_commit.borrow_mut().take();
    if let Some(err) = next_err {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

/// Scriptable `KvStore` wrapper over [`ScopedMemKvStore`].
#[derive(Clone)]
pub struct FaultStore {
  inner: ScopedMemKvStore,
  state: FaultState,
}

impl FaultStore {
  /// Wraps the keyspace store inside `cluster` with `state`.
  pub fn new(cluster: &MockKvCluster, keyspace: &str, state: FaultState) -> KvResult<Self> {
    Ok(Self {
      inner: cluster.scoped_by_name(keyspace)?,
      state,
    })
  }

  /// Borrows the shared fault state.
  pub fn state(&self) -> &FaultState {
    &self.state
  }
}

impl KvStore for FaultStore {
  type Txn = FaultTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    self
      .state
      .scan_cnt
      .set(self.state.scan_cnt.get().saturating_add(1));
    self.state.record_scan_ts(&range.start, read_ts);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
    let cnt = self.state.commit_cnt.get().saturating_add(1);
    self.state.commit_cnt.set(cnt);
    if self.state.fail_at_commit.get() == Some(cnt) {
      self.state.fail_at_commit.set(None);
      return Err(KvErr::Unavailable("injected fail_at_commit".into()));
    }
    if self
      .state
      .commit_limit
      .get()
      .is_some_and(|limit| cnt > limit)
    {
      return Err(KvErr::Unavailable("injected commit limit".into()));
    }
    if let Some(err) = self.state.fail_next_commit.borrow_mut().take() {
      return Err(err);
    }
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
    Ok(FaultTxn {
      inner: self.inner.begin(deadline).await?,
      state: self.state.clone(),
      mutation_cnt: 0,
      deletes_watched_key: false,
    })
  }
}
