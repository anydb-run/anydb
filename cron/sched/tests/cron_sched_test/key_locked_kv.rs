//! Mock `KvStore` wrapper injecting `KvErr::KeyLocked` faults on targeted keys and ranges.

use std::{cell::Cell, rc::Rc};

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LockAt {
  Scan,
  Get,
}

pub(crate) struct TxnLock {
  pub(crate) at: LockAt,
  pub(crate) prefix_li: Vec<Vec<u8>>,
  pub(crate) active: Cell<bool>,
  pub(crate) hits: Cell<usize>,
}

impl TxnLock {
  fn blocks(&self, at: LockAt, key: &[u8]) -> bool {
    if self.active.get() && self.at == at && self.prefix_li.iter().any(|p| key.starts_with(p)) {
      self.hits.set(self.hits.get() + 1);
      true
    } else {
      false
    }
  }
}

// Shared lock predicate for both transaction and LATEST reads: `lock_reads`
// fails every read, while `txn_lock` follows `LsmKvStore` semantics where a
// LATEST read also observes a locked key or an unresolved intent.
fn read_locked(
  lock_reads: &Rc<Cell<bool>>,
  txn_lock: Option<&Rc<TxnLock>>,
  at: LockAt,
  key: &[u8],
) -> bool {
  lock_reads.get() || txn_lock.is_some_and(|lock| lock.blocks(at, key))
}

fn read_keys_locked(
  lock_reads: &Rc<Cell<bool>>,
  txn_lock: Option<&Rc<TxnLock>>,
  key_li: &[&[u8]],
) -> bool {
  lock_reads.get()
    || txn_lock.is_some_and(|lock| key_li.iter().any(|key| lock.blocks(LockAt::Get, key)))
}

pub(crate) fn with_txn_lock(inner: MemKvStore, lock: Rc<TxnLock>) -> impl KvStore + Clone {
  KeyLockedKvStore {
    inner,
    lock_reads: Rc::default(),
    txn_lock: Some(lock),
  }
}

#[derive(Clone)]
pub(super) struct KeyLockedKvStore {
  pub(super) inner: MemKvStore,
  pub(super) lock_reads: Rc<Cell<bool>>,
  pub(super) txn_lock: Option<Rc<TxnLock>>,
}

pub(super) struct KeyLockedKvTxn<T> {
  inner: T,
  lock_reads: Rc<Cell<bool>>,
  txn_lock: Option<Rc<TxnLock>>,
}

impl<T: KvTxn> KvTxn for KeyLockedKvTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if read_keys_locked(&self.lock_reads, self.txn_lock.as_ref(), key_li) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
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

impl KvStore for KeyLockedKvStore {
  type Txn = KeyLockedKvTxn<<MemKvStore as KvStore>::Txn>;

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
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if read_locked(&self.lock_reads, self.txn_lock.as_ref(), LockAt::Get, key) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if read_keys_locked(&self.lock_reads, self.txn_lock.as_ref(), key_li) {
      return Err(KvErr::KeyLocked);
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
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
    if read_locked(
      &self.lock_reads,
      self.txn_lock.as_ref(),
      LockAt::Scan,
      &range.start,
    ) {
      return Err(KvErr::KeyLocked);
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
    Ok(KeyLockedKvTxn {
      inner: self.inner.begin(deadline).await?,
      lock_reads: Rc::clone(&self.lock_reads),
      txn_lock: self.txn_lock.clone(),
    })
  }
}
