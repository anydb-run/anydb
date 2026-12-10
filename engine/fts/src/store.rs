//! Asynchronous single-core access to the posting-list keyspace.
//!
//! [`GinStore`] borrows the owning transaction mutably and returns `!Send`
//! futures, so a TiKV transaction binds without blocking an `hio` reactor.
//! [`TiKvGinStore`] is the production adapter over one [`SqlTxn`].

use core::future::Future;
use std::time::Instant;

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache};
use anydb_base::{DatabaseId, TenantId, TimeoutBudget, TimeoutKind};
use anydb_kv::{TiKvClient, KvClient};
use anydb_store::SqlTxn;

use crate::{
  KvPair,
  error::{Error, Result},
};

/// Maximum key pairs fetched by one store scan page or batch-get chunk.
pub const SCAN_PAGE: u32 = 1_024;

/// Identity of one document-number sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GinDocKey {
  /// Tenant owning the sequence.
  pub tenant_id: TenantId,
  /// Database owning the sequence.
  pub db_id: DatabaseId,
}

impl GinDocKey {
  /// Builds one sequence identity.
  #[inline]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self { tenant_id, db_id }
  }
}

/// Document-number context of one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinWriteKey {
  /// Owning sequence.
  pub doc: GinDocKey,
  /// Wall-clock millisecond passed to the adaptive allocator.
  pub now_ms: u64,
  /// Statement budget bounding the sequence refill.
  pub budget: TimeoutBudget,
}

impl GinWriteKey {
  /// Builds one write context.
  #[inline]
  pub const fn new(doc: GinDocKey, now_ms: u64, budget: TimeoutBudget) -> Self {
    Self {
      doc,
      now_ms,
      budget,
    }
  }
}

/// Allocates globally unique monotonic GIN document numbers.
///
/// The production implementation is
/// [`anydb_autoid::BoundedAutoIdCache`], which reserves windows with a CAS on
/// the cluster-wide `SYS_AUTOID` row in an independent system transaction.
pub trait GinDocAlloc {
  /// Allocates one document number under `budget`.
  fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64>>;
}

impl<S: AutoIdStore> GinDocAlloc for BoundedAutoIdCache<S> {
  async fn next_doc_id(&self, key: GinDocKey, now_ms: u64, budget: TimeoutBudget) -> Result<u64> {
    let auto_key = AutoIdKey::system(AutoIdKind::GinDoc, key.tenant_id.get(), key.db_id.get());
    let raw = self
      .alloc_one_budget(auto_key, AutoIdKind::GinDoc, now_ms, budget)
      .await?;
    u64::try_from(raw).map_err(|_| Error::GinDocId(raw))
  }
}

/// Asynchronous single-core access to the posting-list keyspace.
///
/// Every method borrows the owning transaction mutably and the returned future
/// is `!Send`, so a TiKV transaction binds without blocking an `hio` reactor.
pub trait GinStore {
  /// Reads one key.
  fn get(
    &mut self,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Option<Vec<u8>>>>;

  /// Reads multiple keys in order.
  fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<Option<Vec<u8>>>>>;

  /// Stores one key, overwriting any previous value.
  fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Removes one key.
  fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Scans at most `limit` pairs of the half-open range `[begin, end)`.
  ///
  /// An empty `end` means unbounded. Pagination keeps one compaction or prefix
  /// query from materializing the whole index.
  fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<KvPair>>>;
}

/// One TiKV SQL transaction presented as a [`GinStore`].
pub struct TiKvGinStore<'a, B: KvClient = TiKvClient> {
  txn: &'a mut SqlTxn<B>,
}

impl<'a, B: KvClient> TiKvGinStore<'a, B> {
  /// Wraps one open transaction.
  #[inline]
  pub fn new(txn: &'a mut SqlTxn<B>) -> Self {
    Self { txn }
  }

  /// Borrows the wrapped transaction.
  #[inline]
  pub fn txn(&self) -> &SqlTxn<B> {
    self.txn
  }
}

impl<B: KvClient> TiKvGinStore<'_, B> {
  /// Rejects an expired budget, then applies it to the wrapped transaction.
  #[inline]
  fn arm(&mut self, budget: TimeoutBudget) -> Result<()> {
    check_budget(budget)?;
    self.txn.set_budget(budget);
    Ok(())
  }
}

impl<B: KvClient> GinStore for TiKvGinStore<'_, B> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    self.arm(budget)?;
    self.txn.get(key).await.map_err(Error::from)
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.arm(budget)?;
    self.txn.batch_get(key_li).await.map_err(Error::from)
  }

  async fn put(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    self.txn.put(key, value).map_err(Error::from)
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    self.txn.delete(key).map_err(Error::from)
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<Vec<KvPair>> {
    self.arm(budget)?;
    self.txn.scan(begin, end, limit).await.map_err(Error::from)
  }
}

/// Fails as soon as one of the configured deadlines has passed.
#[inline]
pub(crate) fn check_budget(budget: TimeoutBudget) -> Result<()> {
  budget
    .expired_kind(Instant::now())
    .map_or(Ok(()), |kind: TimeoutKind| Err(Error::Timeout(kind)))
}

/// Reads `key_li` in bounded [`SCAN_PAGE`] chunks, checking the budget between
/// chunks so a wide lookup cannot outlive its statement.
pub(crate) async fn batch_get_page(
  store: &mut impl GinStore,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<Vec<Option<Vec<u8>>>> {
  let mut out = Vec::with_capacity(key_li.len());
  for chunk in key_li.chunks(SCAN_PAGE as usize) {
    check_budget(budget)?;
    out.extend(store.batch_get(chunk, budget).await?);
  }
  Ok(out)
}
