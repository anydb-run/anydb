use core::{cell::Cell, pin::pin, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::{Either, select};
use hio_exec::sleep;
use hio_sync::Notify;
use hlc_clock::HlcTs;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CommitFault {
  LostCommitted,
  LostRolledBack,
  PausePublishCommit,
}

#[derive(Default)]
pub(super) struct FaultKvCtrl {
  pub(super) commit_fault: Cell<Option<CommitFault>>,
  pub(super) paused_commit: Cell<bool>,
  pub(super) pause_commit_hit: Notify,
  pub(super) hold_commit: Cell<bool>,
  pub(super) resume_commit: Notify,
  pub(super) scan_cnt: Cell<usize>,
  pub(super) pass_cnt: Cell<usize>,
}

#[derive(Clone)]
pub(super) struct FaultKvStore {
  inner: MemKvStore,
  pub(super) ctrl: Rc<FaultKvCtrl>,
}

impl FaultKvStore {
  pub(super) fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultKvCtrl::default()),
    }
  }
}

pub(super) struct FaultKvTxn {
  inner: MemKvTxn,
  ctrl: Rc<FaultKvCtrl>,
  publishes: bool,
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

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
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self
      .ctrl
      .scan_cnt
      .set(self.ctrl.scan_cnt.get().saturating_add(1));
    if range.start.as_slice() == b"s\x08".as_slice()
      && range.end.as_slice() == b"s\x09".as_slice()
      && range.limit == 1
    {
      self
        .ctrl
        .pass_cnt
        .set(self.ctrl.pass_cnt.get().saturating_add(1));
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
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      ctrl: Rc::clone(&self.ctrl),
      publishes: false,
    })
  }
}

impl CdcSource for FaultKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

impl KvTxn for FaultKvTxn {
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
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if matches!(cond, WriteCond::IfVersion(_)) {
      self.publishes = true;
    }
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
    if self.publishes
      && let Some(fault) = self.ctrl.commit_fault.take()
    {
      match fault {
        CommitFault::LostCommitted => {
          let _ = self.inner.commit(fence_li, deadline).await?;
          return Err(KvErr::Undetermined);
        }
        CommitFault::LostRolledBack => {
          self.inner.rollback().await?;
          return Err(KvErr::Undetermined);
        }
        CommitFault::PausePublishCommit => {
          self.ctrl.paused_commit.set(true);
          self.ctrl.pause_commit_hit.notify_one();
          while self.ctrl.hold_commit.get() {
            self.ctrl.resume_commit.notified().await;
          }
        }
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

pub(super) async fn wait_pass_after(
  ctrl: &FaultKvCtrl,
  target: usize,
  timeout: Duration,
  label: &str,
) {
  let mut deadline = pin!(sleep(timeout));
  while ctrl.pass_cnt.get() < target {
    let mut tick = pin!(sleep(Duration::from_millis(5)));
    let step = pin!(select(&mut deadline, &mut tick));
    if matches!(step.await, Either::Left(())) {
      panic!("timed out waiting for {label}");
    }
  }
}
