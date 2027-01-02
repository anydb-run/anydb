//! Asynchronous single-core access to the posting-list keyspace.
//!
//! [`GinStore`] borrows the owning transaction mutably and returns `!Send`
//! futures, so a KV transaction binds without blocking an `hio` reactor.
//! [`KvGinStore`] is the production adapter over one [`SqlTxn`].

use core::future::Future;
use std::{collections::BTreeMap, vec::IntoIter};

use anydb_autoid::{AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache};
use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_store::{SqlTxn, sidecar_object_byte};
use ordkey::next_key;

use crate::{
  KvPair,
  error::{Error, Result},
  key::{ScanSpan, past_end},
};

/// Maximum key pairs fetched by one store scan page or batch-get chunk.
pub const SCAN_PAGE: u32 = 1_024;

/// Identity of one document-number sequence.
///
/// A sequence is scoped to one physical index so document numbers stay dense:
/// two indices of one database no longer interleave their allocations and leave
/// holes in each other's `RoaringBitmap`. An unscoped key keeps the historical
/// per-database sequence for callers that allocate outside an index write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct GinDocKey {
  /// Org owning the sequence.
  pub org_id: OrgId,
  /// Database owning the sequence.
  pub db_id: DatabaseId,
  /// Physical table of the owning index when scoped.
  phys_table_id: i64,
  /// Index of the owning index when scoped.
  index_id: IndexId,
  /// Whether the index identity participates in the sequence key.
  scoped: bool,
}

impl GinDocKey {
  /// Builds one database-wide sequence identity.
  #[inline]
  pub const fn new(org_id: OrgId, db_id: DatabaseId) -> Self {
    Self {
      org_id,
      db_id,
      phys_table_id: 0,
      index_id: IndexId::new(0),
      scoped: false,
    }
  }

  /// Builds one sequence identity scoped to a physical index.
  #[inline]
  pub const fn for_index(
    org_id: OrgId,
    db_id: DatabaseId,
    phys_table_id: i64,
    index_id: IndexId,
  ) -> Self {
    Self {
      org_id,
      db_id,
      phys_table_id,
      index_id,
      scoped: true,
    }
  }

  /// Narrows an unscoped key to the physical index of one operator.
  ///
  /// An already scoped key stays unchanged, so a caller may pre-scope a write
  /// context without the operator widening it again.
  #[inline]
  pub const fn scope(self, phys_table_id: i64, index_id: IndexId) -> Self {
    if self.scoped {
      self
    } else {
      Self::for_index(self.org_id, self.db_id, phys_table_id, index_id)
    }
  }

  /// Durable `SYS_AUTOID` key of this sequence.
  ///
  /// A scoped sequence places `(phys_table_id, index_id)` directly into the
  /// [`AutoIdKind::GinDoc`] domain so two indices never collide or share a
  /// watermark, while an unscoped sequence stays at `(0, 0)`.
  #[inline]
  pub(crate) fn try_auto_id_key(self) -> Result<AutoIdKey> {
    if self.scoped {
      let table_id = u64::try_from(self.phys_table_id)
        .map_err(|_| Error::CorruptRow("invalid fts phys_table_id"))?;
      Ok(AutoIdKey::domain(
        AutoIdKind::GinDoc,
        self.org_id.get(),
        self.db_id.get(),
        table_id,
        self.index_id.get(),
      ))
    } else {
      Ok(AutoIdKey::system(
        AutoIdKind::GinDoc,
        self.org_id.get(),
        self.db_id.get(),
      ))
    }
  }
}

/// Document-number context of one write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GinWriteKey {
  /// Owning sequence.
  pub doc: GinDocKey,
  /// Write timestamp in milliseconds.
  ///
  /// It selects the delta generation of every row this write stages and feeds
  /// the adaptive allocator's refill cooldown. The engine never samples a clock
  /// of its own, so a caller passes its HLC/TSO physical timestamp.
  pub now_ms: u64,
  /// Statement budget bounding the sequence refill and every staged row.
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
    let auto_key = key.try_auto_id_key()?;
    let raw = self
      .alloc_one_budget(auto_key, AutoIdKind::GinDoc, now_ms, budget)
      .await?;
    u64::try_from(raw).map_err(|_| Error::GinDocId(raw))
  }
}

/// Asynchronous single-core access to the posting-list keyspace.
///
/// Every method borrows the owning transaction mutably and the returned future
/// is `!Send`, so a KV transaction binds without blocking an `hio` reactor.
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

  /// Stores one newly allocated key known to have no prior value (`before = None`),
  /// skipping any pre-write `txn.get` lookup for sidecar byte accounting.
  fn put_fresh(
    &mut self,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    self.put(key, value, budget)
  }

  /// Prewarms prior value widths for a batch of keys that may already exist before `put`.
  fn prewarm_before_put(
    &mut self,
    _key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Stores one key while enforcing a write precondition at commit.
  ///
  /// A mutable mapping row such as the non-direct handle row is read before
  /// it is replaced. Carrying the observed existence into commit makes
  /// the replace fail instead of resurrecting a row a concurrent deletion
  /// removed; the per-key write conflict still rejects a concurrent value
  /// change at the same commit point.
  fn put_with_cond(
    &mut self,
    key: &[u8],
    value: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Removes one key.
  fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> impl Future<Output = Result<()>>;

  /// Removes one key while enforcing a write precondition at commit.
  fn delete_with_cond(
    &mut self,
    key: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Scans at most `limit` pairs of the half-open range starting at `begin`.
  ///
  /// `end` is `None` for an unbounded upper bound, so a prefix range at the
  /// keyspace edge stays explicit instead of collapsing to an empty key.
  /// Pagination keeps one compaction or prefix query from materializing the
  /// whole index.
  fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<KvPair>>>;
}

/// One SQL transaction presented as a [`GinStore`].
pub struct KvGinStore<'a, B: KvStore> {
  txn: &'a mut SqlTxn<B>,
  seen: BTreeMap<Vec<u8>, Option<u64>>,
}

impl<'a, B: KvStore> KvGinStore<'a, B> {
  /// Wraps one open transaction.
  #[inline]
  pub fn new(txn: &'a mut SqlTxn<B>) -> Self {
    Self {
      txn,
      seen: BTreeMap::new(),
    }
  }

  /// Borrows the wrapped transaction.
  #[inline]
  pub fn txn(&self) -> &SqlTxn<B> {
    self.txn
  }
}

impl<B: KvStore> KvGinStore<'_, B> {
  /// Rejects an expired budget, then applies it to the wrapped transaction.
  #[inline]
  fn arm(&mut self, budget: TimeoutBudget) -> Result<()> {
    check_budget(budget)?;
    self.txn.set_budget(budget);
    Ok(())
  }

  /// Tracks one observed or written value width so the next transition is exact.
  fn remember(&mut self, key: &[u8], width: Option<u64>) {
    self.seen.insert(key.to_vec(), width);
  }

  /// Loads the value width before a write, checking local cache before `txn.get`.
  async fn before_width(&mut self, key: &[u8]) -> Result<Option<u64>> {
    if let Some(width) = self.seen.get(key) {
      return Ok(*width);
    }
    let width = self
      .txn
      .get(key)
      .await
      .map_err(Error::from)?
      .as_deref()
      .map(|raw| sidecar_object_byte(key, raw));
    self.remember(key, width);
    Ok(width)
  }

  /// Records one put transition after the transaction accepted the write.
  fn record_put(&mut self, key: &[u8], before: Option<u64>, value: &[u8]) {
    let after = sidecar_object_byte(key, value);
    let delta = i64::try_from(after)
      .unwrap_or(i64::MAX)
      .saturating_sub(i64::try_from(before.unwrap_or(0)).unwrap_or(i64::MAX));
    self.txn.record_sidecar_delta(delta);
    self.remember(key, Some(after));
  }

  /// Records one delete transition after the transaction accepted the delete.
  fn record_delete(&mut self, key: &[u8], before: Option<u64>) {
    let delta = i64::try_from(before.unwrap_or(0))
      .unwrap_or(i64::MAX)
      .saturating_neg();
    self.txn.record_sidecar_delta(delta);
    self.remember(key, None);
  }
}

impl<B: KvStore> GinStore for KvGinStore<'_, B> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    self.arm(budget)?;
    let value = self.txn.get(key).await.map_err(Error::from)?;
    let width = value.as_deref().map(|raw| sidecar_object_byte(key, raw));
    self.remember(key, width);
    Ok(value)
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.arm(budget)?;
    let value_li = self.txn.batch_get(key_li).await.map_err(Error::from)?;
    for (key, value) in key_li.iter().zip(value_li.iter()) {
      let width = value.as_deref().map(|raw| sidecar_object_byte(key, raw));
      self.remember(key, width);
    }
    Ok(value_li)
  }

  async fn put(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    let before = self.before_width(key).await?;
    self.txn.put(key, value).map_err(Error::from)?;
    self.record_put(key, before, value);
    Ok(())
  }

  async fn put_fresh(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    self.txn.put(key, value).map_err(Error::from)?;
    self.record_put(key, None, value);
    Ok(())
  }

  async fn prewarm_before_put(&mut self, key_li: &[Vec<u8>], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    let unseen: Vec<Vec<u8>> = key_li
      .iter()
      .filter(|key| !self.seen.contains_key(key.as_slice()))
      .cloned()
      .collect();
    if unseen.is_empty() {
      return Ok(());
    }
    let value_li = self.txn.batch_get(&unseen).await.map_err(Error::from)?;
    if value_li.len() != unseen.len() {
      return Err(Error::BatchSize {
        expected: unseen.len(),
        actual: value_li.len(),
      });
    }
    for (key, value) in unseen.iter().zip(value_li.iter()) {
      let width = value.as_deref().map(|raw| sidecar_object_byte(key, raw));
      self.remember(key, width);
    }
    Ok(())
  }

  async fn put_with_cond(
    &mut self,
    key: &[u8],
    value: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.arm(budget)?;
    let before = self.before_width(key).await?;
    self
      .txn
      .put_with_cond(key, value, cond)
      .map_err(Error::from)?;
    self.record_put(key, before, value);
    Ok(())
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> Result<()> {
    self.arm(budget)?;
    let before = self.before_width(key).await?;
    self.txn.delete(key).map_err(Error::from)?;
    self.record_delete(key, before);
    Ok(())
  }

  async fn delete_with_cond(
    &mut self,
    key: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.arm(budget)?;
    let before = self.before_width(key).await?;
    self.txn.delete_with_cond(key, cond).map_err(Error::from)?;
    self.record_delete(key, before);
    Ok(())
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<Vec<KvPair>> {
    self.arm(budget)?;
    let pair_li = self
      .txn
      .scan(begin, end.unwrap_or_default(), limit)
      .await
      .map_err(Error::from)?;
    for (key, value) in &pair_li {
      self.remember(key, Some(sidecar_object_byte(key, value)));
    }
    Ok(pair_li)
  }
}

/// Fails as soon as one of the configured deadlines has passed.
///
/// Delegates to the shared [`TimeoutBudget::check`] and only translates the
/// base error into the GIN error type.
#[inline]
pub(crate) fn check_budget(budget: TimeoutBudget) -> Result<()> {
  budget.check_now().map_err(Error::from)
}

/// A page cursor owns no transaction borrow, so two ranges can be merged
/// on the same snapshot. A row stays available until the consumer advances.
pub(crate) struct Scan {
  span: ScanSpan,
  page: IntoIter<KvPair>,
  done: bool,
}

impl Scan {
  pub(crate) fn new(span: ScanSpan) -> Self {
    Self {
      span,
      page: Vec::new().into_iter(),
      done: false,
    }
  }

  pub(crate) async fn peek(
    &mut self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<Option<&KvPair>> {
    if self.page.len() == 0 && !self.done {
      check_budget(budget)?;
      let end = self.span.end.as_deref();
      let page = store.scan(&self.span.begin, end, SCAN_PAGE, budget).await?;
      self.done = page.len() < SCAN_PAGE as usize;
      if !self.done
        && let Some((key, _)) = page.last()
      {
        self.span.begin = next_key(key);
        self.done = past_end(&self.span.begin, end);
      }
      self.page = page.into_iter();
    }
    Ok(self.page.as_slice().first())
  }

  pub(crate) fn advance(&mut self) {
    self.page.next();
  }
}

/// Every caller bounds its own key page. Missing rows occupy a None slot.
pub(crate) async fn batch_get_page(
  store: &mut impl GinStore,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<Vec<Option<Vec<u8>>>> {
  check_budget(budget)?;
  let raw_li = store.batch_get(key_li, budget).await?;
  if key_li.len() != raw_li.len() {
    return Err(Error::BatchSize {
      expected: key_li.len(),
      actual: raw_li.len(),
    });
  }
  Ok(raw_li)
}

/// Commits `pair_li` in bounded [`SCAN_PAGE`] batches.
///
/// When `known_absent` is `true`, all keys are freshly allocated and written via
/// [`GinStore::put_fresh`] without pre-write reads. Otherwise unseen keys in each
/// chunk are prewarmed with a single batched read before calling [`GinStore::put`].
pub(crate) async fn put_page(
  store: &mut impl GinStore,
  pair_li: &[KvPair],
  known_absent: bool,
  budget: TimeoutBudget,
) -> Result<()> {
  for chunk in pair_li.chunks(SCAN_PAGE as usize) {
    check_budget(budget)?;
    if known_absent {
      for (key, value) in chunk {
        store.put_fresh(key, value, budget).await?;
      }
    } else {
      let keys: Vec<Vec<u8>> = chunk.iter().map(|(k, _)| k.clone()).collect();
      store.prewarm_before_put(&keys, budget).await?;
      for (key, value) in chunk {
        store.put(key, value, budget).await?;
      }
    }
  }
  Ok(())
}
