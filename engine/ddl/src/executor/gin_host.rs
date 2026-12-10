//! Production GIN backfill host over the `anydb_fts` sharded posting engine.
//!
//! The DDL executor owns paging, deadlines and the durable job cursor, while
//! this host turns each page of encoded table rows into sharded GIN writes on
//! the caller's transaction. It is the concrete counterpart of [`NoGinHost`],
//! which only exists for executors that deliberately reject GIN builds.

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId, TimeoutBudget, TimeoutKind, now_us};
use anydb_fts::{GinDocAlloc, GinDocKey, GinWriteKey, ShardedGin, TiKvGinStore};
use anydb_kv::{KvClient, TiKvClient};
use anydb_store::SqlTxn;
use hio_sync::AbortToken;

use super::{GinBackfillHost, GinPage};
use crate::error::{Error, Result};

/// GIN backfill host bound to one open transaction and one document allocator.
pub struct ShardedGinHost<'a, A: GinDocAlloc, B: KvClient = TiKvClient> {
  gin: ShardedGin,
  store: TiKvGinStore<'a, B>,
  alloc: &'a A,
  tenant_id: u64,
  db_id: u64,
  col_id: ColId,
}

impl<'a, A: GinDocAlloc, B: KvClient> ShardedGinHost<'a, A, B> {
  /// Wraps one index, transaction and document allocator.
  #[must_use]
  pub fn new(
    gin: ShardedGin,
    txn: &'a mut SqlTxn<B>,
    alloc: &'a A,
    tenant_id: u64,
    db_id: u64,
    col_id: ColId,
  ) -> Self {
    Self {
      gin,
      store: TiKvGinStore::new(txn),
      alloc,
      tenant_id,
      db_id,
      col_id,
    }
  }

  /// Index writes accumulated in the wrapped transaction.
  #[inline]
  pub fn store(&self) -> &TiKvGinStore<'a, B> {
    &self.store
  }
}

impl<A: GinDocAlloc, B: KvClient> GinBackfillHost for ShardedGinHost<'_, A, B> {
  async fn apply_page(
    &mut self,
    page: GinPage<'_>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    if abort.is_aborted() {
      return Err(Error::Timeout(TimeoutKind::Statement));
    }
    let write = GinWriteKey::new(
      GinDocKey::new(TenantId::new(self.tenant_id), DatabaseId::new(self.db_id)),
      u64::try_from(now_us()).unwrap_or(0) / 1_000,
      budget,
    );
    let mut applied = 0;
    for (key, value) in page.row_li {
      let handle = page.store.decode_row_handle(key)?;
      let value_li = page.store.decode_projected(value, &[self.col_id])?;
      if let Some(OwnedDatum::Text(text)) = value_li.first() {
        self
          .gin
          .insert_text(&mut self.store, self.alloc, write, &handle, text.as_str())
          .await?;
      }
      applied += 1;
    }
    Ok(applied)
  }
}
