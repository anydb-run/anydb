//! Asynchronous GIN store over the owning TiKV transaction.
//!
//! The adapter layers the shared `anydb_fts` posting engine directly over one
//! `TiKvTxn`, so an index write participates in the caller's transaction and a
//! query reads one consistent snapshot. No posting list is ever resident.

use anydb_base::TimeoutBudget;
use anydb_fts::{GinDocAlloc, GinDocKey, GinStore, KvPair};
use anydb_kv::{KvClient, TiKvTxn};

/// GIN store backed by one open transaction.
pub struct TxnGinStore<'a, B: KvClient + Clone + 'static> {
  txn: &'a mut TiKvTxn<B>,
}

impl<'a, B: KvClient + Clone + 'static> TxnGinStore<'a, B> {
  /// Wraps one open transaction.
  #[inline]
  pub fn new(txn: &'a mut TiKvTxn<B>) -> Self {
    Self { txn }
  }
}

impl<B: KvClient + Clone + 'static> GinStore for TxnGinStore<'_, B> {
  async fn get(
    &mut self,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Option<Vec<u8>>> {
    self.txn.get(key).await.map_err(kv_err)
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<Option<Vec<u8>>>> {
    self.txn.batch_get(key_li).await.map_err(kv_err)
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.txn.put(key, value).map_err(kv_err)
  }

  async fn delete(&mut self, key: &[u8], _budget: TimeoutBudget) -> anydb_fts::Result<()> {
    self.txn.delete(key).map_err(kv_err)
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<KvPair>> {
    self.txn.scan(begin, end, limit).await.map_err(kv_err)
  }
}

/// Maps one storage failure onto the GIN index error family.
fn kv_err(err: anydb_kv::KvError) -> anydb_fts::Error {
  anydb_fts::Error::Index(anydb_index::Error::from(err))
}

/// GIN allocator that returns the caller-chosen document number.
///
/// The search engine allocates one cluster timestamp per document write, so
/// the same number identifies the GIN document, the HNSW node and the stored
/// document row without a second sequence.
#[derive(Debug, Clone, Copy)]
pub struct FixedDocAlloc(pub u64);

impl GinDocAlloc for FixedDocAlloc {
  async fn next_doc_id(
    &self,
    _key: GinDocKey,
    _now_ms: u64,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<u64> {
    Ok(self.0)
  }
}
