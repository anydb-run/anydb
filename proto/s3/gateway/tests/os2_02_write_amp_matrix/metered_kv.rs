//! Metered `KvStore` + `CdcSource` wrapper with fault-injection hooks for `OS2_02` matrix tests.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_obj_s3::key::{OBJ_OBJECT_CURRENT, OBJ_PACK_CATALOG, OBJ_PREFIX};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};

#[derive(Default)]
struct KvMeterState {
  write_ops: u64,
  write_bytes: u64,
  txn_commits: u64,
  fail_next_pack_catalog_put: Cell<bool>,
  fail_next_compact_commit: Cell<bool>,
  fail_pub_cur_key: Option<Vec<u8>>,
  fail_pub_undetermined_after_commit: Option<Vec<u8>>,
  fail_pub_undetermined_after_rollback: Option<Vec<u8>>,
}

/// Deterministic `!Send` metered KV wrapper supporting one-shot fault injection.
#[derive(Clone)]
pub(crate) struct MeteredKvStore {
  inner: MemKvStore,
  st: Rc<RefCell<KvMeterState>>,
}

impl MeteredKvStore {
  pub(crate) fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      st: Rc::new(RefCell::new(KvMeterState::default())),
    }
  }

  pub(crate) fn reset_counters(&self) {
    let mut s = self.st.borrow_mut();
    s.write_ops = 0;
    s.write_bytes = 0;
    s.txn_commits = 0;
  }

  pub(crate) fn write_bytes(&self) -> u64 {
    self.st.borrow().write_bytes
  }

  pub(crate) fn txn_commits(&self) -> u64 {
    self.st.borrow().txn_commits
  }

  pub(crate) fn fail_next_pack_catalog_put(&self) {
    self.st.borrow().fail_next_pack_catalog_put.set(true);
  }

  pub(crate) fn fail_next_compact_commit(&self) {
    self.st.borrow().fail_next_compact_commit.set(true);
  }

  pub(crate) fn fail_pub_for_key(&self, cur_key: Vec<u8>) {
    self.st.borrow_mut().fail_pub_cur_key = Some(cur_key);
  }

  pub(crate) fn fail_pub_undetermined_committed_for_key(&self, cur_key: Vec<u8>) {
    self.st.borrow_mut().fail_pub_undetermined_after_commit = Some(cur_key);
  }

  pub(crate) fn fail_pub_undetermined_rollback_for_key(&self, cur_key: Vec<u8>) {
    self.st.borrow_mut().fail_pub_undetermined_after_rollback = Some(cur_key);
  }
}

pub(crate) struct MeteredKvTxn {
  inner: MemKvTxn,
  st: Rc<RefCell<KvMeterState>>,
  ops: u64,
  bytes: u64,
  has_pack_catalog: bool,
  cur_keys: Vec<Vec<u8>>,
}

impl MeteredKvTxn {
  fn track_write(&mut self, key: &[u8], val_len: usize) {
    self.ops += 1;
    self.bytes += (key.len() + val_len) as u64;
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.has_pack_catalog = true;
    }
    if key.starts_with(&[OBJ_PREFIX, OBJ_OBJECT_CURRENT]) {
      self.cur_keys.push(key.to_vec());
    }
  }
}

impl KvTxn for MeteredKvTxn {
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
    self.track_write(&key, val.len());
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_write(&key, val.len());
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.track_write(&key, 0);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_write(&key, 0);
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
    let undetermined_commit = {
      let mut s = self.st.borrow_mut();
      let matched = s
        .fail_pub_undetermined_after_commit
        .as_ref()
        .is_some_and(|target| self.cur_keys.iter().any(|k| k == target));
      if matched {
        s.fail_pub_undetermined_after_commit = None;
      }
      matched
    };
    if undetermined_commit {
      let _ = self.inner.commit(fence_li, deadline).await?;
      return Err(KvErr::Undetermined);
    }
    let undetermined_rollback = {
      let mut s = self.st.borrow_mut();
      let matched = s
        .fail_pub_undetermined_after_rollback
        .as_ref()
        .is_some_and(|target| self.cur_keys.iter().any(|k| k == target));
      if matched {
        s.fail_pub_undetermined_after_rollback = None;
      }
      matched
    };
    if undetermined_rollback {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Undetermined);
    }
    let fail_compact = self.has_pack_catalog && self.st.borrow().fail_next_compact_commit.get();
    if fail_compact {
      self.st.borrow().fail_next_compact_commit.set(false);
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable(Box::from(
        "injected compact commit fault",
      )));
    }
    let fail_pub = {
      let s = self.st.borrow();
      s.fail_pub_cur_key
        .as_ref()
        .is_some_and(|target| self.cur_keys.iter().any(|k| k == target))
    };
    if fail_pub {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Unavailable(Box::from(
        "injected object publication fault",
      )));
    }
    let res = self.inner.commit(fence_li, deadline).await?;
    let mut s = self.st.borrow_mut();
    s.txn_commits += 1;
    s.write_ops += self.ops;
    s.write_bytes += self.bytes;
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for MeteredKvStore {
  type Txn = MeteredKvTxn;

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
    let is_cat_put = item_li.iter().any(|item| {
      item.key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) && matches!(item.op, WriteOp::Put(_))
    });
    if is_cat_put && self.st.borrow().fail_next_pack_catalog_put.replace(false) {
      return Err(KvErr::Unavailable(Box::from(
        "injected pack catalog write fault",
      )));
    }
    let ts = self.inner.write_batch(fence_li, item_li, deadline).await?;
    let bytes: u64 = item_li
      .iter()
      .map(|item| {
        let vlen = match &item.op {
          WriteOp::Put(v) => v.len(),
          WriteOp::Delete => 0,
        };
        (item.key.len() + vlen) as u64
      })
      .sum();
    let mut s = self.st.borrow_mut();
    s.write_ops += item_li.len() as u64;
    s.write_bytes += bytes;
    Ok(ts)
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
    Ok(MeteredKvTxn {
      inner: self.inner.begin(deadline).await?,
      st: Rc::clone(&self.st),
      ops: 0,
      bytes: 0,
      has_pack_catalog: false,
      cur_keys: Vec::new(),
    })
  }
}

impl CdcSource for MeteredKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}
