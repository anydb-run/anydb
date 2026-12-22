//! Minimal `Send + Sync` backend used only by compile-time threading checks.
//!
//! The production and simulator clients are deliberately single-core handles
//! that own `Rc`, so neither can prove the store's conditional `Send + Sync`
//! guarantee. This zero-sized backend never performs I/O; it only satisfies the
//! trait bounds needed to name a concrete `OrgStore` type.

use std::time::Instant;

use anydb_spi_kv::{
  CommitRes, KeyRange, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem,
};
use hlc_clock::HlcTs;

/// Transaction type that is `Send + Sync` without performing any work.
#[derive(Clone, Copy, Default)]
pub struct SyncTxn;

impl KvTxn for SyncTxn {
  fn start_ts(&self) -> HlcTs {
    unimplemented!("compile-time threading check")
  }

  async fn get(&self, _key: &[u8], _deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    unimplemented!("compile-time threading check")
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    unimplemented!("compile-time threading check")
  }

  async fn scan(&self, _range: &KeyRange, _deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    unimplemented!("compile-time threading check")
  }

  fn put(&mut self, _key: Vec<u8>, _val: Vec<u8>) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  fn put_cond(&mut self, _key: Vec<u8>, _val: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  fn delete(&mut self, _key: Vec<u8>) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  fn delete_cond(&mut self, _key: Vec<u8>, _cond: WriteCond) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn lock_keys(
    &mut self,
    _key_li: &[&[u8]],
    _mode: LockMode,
    _wait: LockWaitPolicy,
    _deadline: Option<Instant>,
  ) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn unlock_keys(&mut self, _key_li: &[&[u8]]) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }

  async fn commit(self, _deadline: Option<Instant>) -> KvResult<CommitRes> {
    unimplemented!("compile-time threading check")
  }

  async fn rollback(self) -> KvResult<()> {
    unimplemented!("compile-time threading check")
  }
}

/// Backend type that is `Send + Sync` without performing any work.
#[derive(Clone, Copy, Default)]
pub struct SyncClient;

impl KvStore for SyncClient {
  type Txn = SyncTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    unimplemented!("compile-time threading check")
  }

  async fn get(
    &self,
    _key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    unimplemented!("compile-time threading check")
  }

  async fn batch_get(
    &self,
    _key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    unimplemented!("compile-time threading check")
  }

  async fn scan(
    &self,
    _range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    unimplemented!("compile-time threading check")
  }

  async fn write_batch(
    &self,
    _item_li: &[WriteItem],
    _deadline: Option<Instant>,
  ) -> KvResult<HlcTs> {
    unimplemented!("compile-time threading check")
  }

  async fn delete_range(
    &self,
    _start: &[u8],
    _end: &[u8],
    _deadline: Option<Instant>,
  ) -> KvResult<u64> {
    unimplemented!("compile-time threading check")
  }

  async fn begin(&self, _deadline: Option<Instant>) -> KvResult<Self::Txn> {
    unimplemented!("compile-time threading check")
  }
}
