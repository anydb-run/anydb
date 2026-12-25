//! `KvTxn` wrapper for [`super::NodeKvBackend`].

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, WriteCond,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use super::RemoteKvTxn;

/// Active transaction on [`super::NodeKvBackend`].
pub struct NodeKvTxn(pub(super) RemoteKvTxn);

impl NodeKvTxn {
  /// Returns the number of pessimistic locks currently retained locally (`IF152`).
  #[must_use]
  pub fn held_lock_cnt(&self) -> usize {
    self.0.held_lock_cnt()
  }
}

impl KvTxn for NodeKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.0.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.0.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.0.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.0.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.0.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}
