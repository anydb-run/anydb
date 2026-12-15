//! Secondary-index maintenance inside one data transaction.
//!
//! A data command opens one optimistic transaction and stages its container
//! mutations. Before that transaction commits, [`SearchHook`] reconciles every
//! affected key with the registered indexes through the same transaction, so
//! the data and its index rows become visible at one timestamp. A database
//! without a matching index pays a single generation point read and nothing
//! else.

use core::result::Result as CoreResult;
use std::rc::Rc;

use anydb_base::Error as BaseError;
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_search::{Error as SearchError, OnKind};
use anydb_valkey_store::{Error as StoreError, TxnHook, ValkeyStore, ValkeyType};
use ihash::{HashSet, HashSetExt};

use crate::backend::SearchHandle;

/// Reconciles the search indexes of the keys one data transaction wrote.
pub(crate) struct SearchHook<B: KvClient + 'static> {
  store: Rc<ValkeyStore<B>>,
  engine: SearchHandle<B>,
}

impl<B: KvClient + 'static> SearchHook<B> {
  /// Binds one hook to the store and search engine of a database.
  pub(crate) fn new(store: Rc<ValkeyStore<B>>, engine: SearchHandle<B>) -> Self {
    Self { store, engine }
  }
}

impl<B: KvClient + 'static> TxnHook<B> for SearchHook<B> {
  type Error = StoreError;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, StoreError> {
    let mut flush_li = Vec::new();
    for key in key_li {
      let claim = self.engine.claim_key(txn, key).await.map_err(index_err)?;
      if claim.is_empty() {
        continue;
      }
      match self.store.type_of_txn(txn, key).await? {
        Some(ValkeyType::Hash) => {
          // A rename or copy can replace a JSON document with a hash under the
          // same key, so the stale document of the other kind is removed first.
          // The hash index is rewritten in place, so it is never deleted here.
          if claim.json {
            flush_li.extend(
              self
                .engine
                .on_key_delete_kind(txn, key, OnKind::Json)
                .await
                .map_err(index_err)?,
            );
          }
          if claim.hash {
            let field_li = self.store.hash_pair_li_txn(txn, key).await?;
            flush_li.extend(
              self
                .engine
                .on_hash_raw_write(txn, key, &field_li)
                .await
                .map_err(index_err)?,
            );
          }
        }
        Some(ValkeyType::Json) => {
          // The mirror case: a hash that was replaced by this document must
          // leave every hash index before the JSON document is written.
          if claim.hash {
            flush_li.extend(
              self
                .engine
                .on_key_delete_kind(txn, key, OnKind::Hash)
                .await
                .map_err(index_err)?,
            );
          }
          if claim.json
            && let Some(raw) = self.store.json_byte_txn(txn, key).await?
          {
            flush_li.extend(
              self
                .engine
                .on_json_write(txn, key, &raw)
                .await
                .map_err(index_err)?,
            );
          }
        }
        _ => flush_li.extend(
          self
            .engine
            .on_key_delete(txn, key)
            .await
            .map_err(index_err)?,
        ),
      }
    }
    // A batch transaction may touch the same vector index through several
    // keys or through both an old and a new kind. Flush each index once.
    let mut seen = HashSet::new();
    flush_li.retain(|name| seen.insert(name.clone()));
    Ok(flush_li)
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> CoreResult<(), StoreError> {
    for name in name_li {
      let index = self.engine.index(name).await.map_err(index_err)?;
      self.engine.flush_index(&index).await.map_err(index_err)?;
    }
    Ok(())
  }
}

/// Wraps one search failure as a store-level index error.
fn index_err(err: SearchError) -> StoreError {
  match err {
    SearchError::Base(BaseError::CpuLimit)
    | SearchError::Store(StoreError::Base(BaseError::CpuLimit)) => {
      StoreError::Base(BaseError::CpuLimit)
    }
    other => StoreError::Index(other.to_string().into_boxed_str()),
  }
}
