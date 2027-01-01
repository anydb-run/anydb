//! `KvTxn` wrapper for [`super::NodeKvBackend`].

#[cfg(not(feature = "role-kv"))]
use anydb_spi_kv::KvErr;
#[cfg(feature = "role-kv")]
use anydb_spi_kv::WriteOp;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, WriteCond,
};
use anydb_spi_type::DeadlineMs;
use hlc_clock::HlcTs;

use super::RemoteKvTxn;
#[cfg(feature = "role-kv")]
use super::bypass;
#[cfg(feature = "role-kv")]
use crate::server::kv_remote::check_remote_deadline;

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
    #[cfg(feature = "role-kv")]
    {
      check_remote_deadline(&self.0.store, deadline)?;
      if let Some(item) = self.0.write_map.get(key) {
        return Ok(match &item.op {
          WriteOp::Put(val) => Some(val.clone()),
          WriteOp::Delete => None,
        });
      }
      if let Some(val_opt) =
        bypass::direct_leased_get_versioned(&self.0.store, &self.0.reader, key, deadline).await?
      {
        return Ok(val_opt.map(|v| v.val));
      }
      return self.0.reader.get(&self.0.store.coord, key, deadline).await;
    }
    #[cfg(not(feature = "role-kv"))]
    self.0.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    #[cfg(feature = "role-kv")]
    {
      check_remote_deadline(&self.0.store, deadline)?;
      if let Some(vals) = bypass::direct_txn_batch_get(&self.0, key_li, deadline).await? {
        return Ok(vals);
      }
    }
    self.0.batch_get(key_li, deadline).await
  }

  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.0.scan(range, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.0.scan_into(range, out, deadline)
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

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.0.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.0.unlock_keys(key_li)
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    #[cfg(feature = "role-kv")]
    {
      if let Err(err) = check_remote_deadline(&self.0.store, deadline) {
        if let Some(release_err) =
          bypass::release_local_reader_leases(&self.0.store, &self.0.reader).await
        {
          log::warn!("kv_adapter commit deadline reader lease release failed: {release_err}");
        }
        let _ = self.0.rollback().await;
        return Err(err);
      }
      if let Err(err) = bypass::check_local_fences(&self.0.store, fence_li) {
        let _ = bypass::release_local_reader_leases(&self.0.store, &self.0.reader).await;
        let _ = self.0.rollback().await;
        return Err(err);
      }
    }
    self.0.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    #[cfg(feature = "role-kv")]
    let local_reader_err = bypass::release_local_reader_leases(&self.0.store, &self.0.reader).await;
    #[cfg(not(feature = "role-kv"))]
    let local_reader_err: Option<KvErr> = None;
    let res = self.0.rollback().await;
    match (res, local_reader_err) {
      (Err(err), _) => Err(err),
      (Ok(()), Some(err)) => Err(err),
      (Ok(()), None) => Ok(()),
    }
  }
}
