use std::{cell::Cell, rc::Rc};

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::maybe_yield;
use hlc_clock::HlcTs;

#[derive(Default)]
pub(super) struct ProbeCtrl {
  pub(super) row_prefix: Vec<u8>,
  pub(super) ssi_prefix: Vec<u8>,
  pub(super) pause_on_lock: Cell<bool>,
  pub(super) entered_lock: Cell<bool>,
  pub(super) pause_on_commit: Cell<bool>,
  pub(super) entered_commit: Cell<bool>,
  pub(super) pause_on_batch_get: Cell<bool>,
  pub(super) entered_batch_get: Cell<bool>,
  pub(super) lock_req_cnt: Cell<usize>,
  pub(super) batch_get_cnt: Cell<usize>,
  pub(super) row_scan_cnt: Cell<usize>,
  pub(super) row_sweep_cnt: Cell<usize>,
  pub(super) ssi_scan_cnt: Cell<usize>,
}

impl ProbeCtrl {
  pub(super) fn new(row_prefix: Vec<u8>, ssi_prefix: Vec<u8>) -> Rc<Self> {
    Rc::new(Self {
      row_prefix,
      ssi_prefix,
      ..Self::default()
    })
  }

  fn note_scan(&self, range: &KeyRange) {
    if !self.row_prefix.is_empty() && range.start.starts_with(&self.row_prefix) {
      self
        .row_scan_cnt
        .set(self.row_scan_cnt.get().saturating_add(1));
      if range.start == self.row_prefix {
        self
          .row_sweep_cnt
          .set(self.row_sweep_cnt.get().saturating_add(1));
      }
    } else if !self.ssi_prefix.is_empty() && range.start.starts_with(&self.ssi_prefix) {
      self
        .ssi_scan_cnt
        .set(self.ssi_scan_cnt.get().saturating_add(1));
    }
  }
}

pub(super) async fn wait_flag(flag: &Cell<bool>) {
  while !flag.get() {
    maybe_yield().await;
  }
}

#[derive(Clone)]
pub(super) struct ProbeWrapStore {
  pub(super) inner: ScopedMemKvStore,
  pub(super) ctrl: Rc<ProbeCtrl>,
}

pub(super) struct ProbeWrapTxn {
  inner: <ScopedMemKvStore as KvStore>::Txn,
  ctrl: Rc<ProbeCtrl>,
}

impl KvTxn for ProbeWrapTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .ctrl
      .batch_get_cnt
      .set(self.ctrl.batch_get_cnt.get().saturating_add(1));
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.ctrl.note_scan(range);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ctrl.note_scan(range);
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
    self
      .ctrl
      .lock_req_cnt
      .set(self.ctrl.lock_req_cnt.get().saturating_add(1));
    if self.ctrl.pause_on_lock.get() {
      self.ctrl.entered_lock.set(true);
      while self.ctrl.pause_on_lock.get() {
        maybe_yield().await;
      }
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<anydb_spi_kv::CommitRes> {
    if self.ctrl.pause_on_commit.get() {
      self.ctrl.entered_commit.set(true);
      while self.ctrl.pause_on_commit.get() {
        maybe_yield().await;
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ProbeWrapStore {
  type Txn = ProbeWrapTxn;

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
    self
      .ctrl
      .batch_get_cnt
      .set(self.ctrl.batch_get_cnt.get().saturating_add(1));
    if self.ctrl.pause_on_batch_get.get() {
      self.ctrl.entered_batch_get.set(true);
      while self.ctrl.pause_on_batch_get.get() {
        maybe_yield().await;
      }
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.ctrl.note_scan(range);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.ctrl.note_scan(range);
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
    let inner = self.inner.begin(deadline).await?;
    Ok(ProbeWrapTxn {
      inner,
      ctrl: Rc::clone(&self.ctrl),
    })
  }
}
