//! Transactional write hooks shared by Hash and JSON mutations.
//!
//! Every hook reads the per-database `schema_gen` row before doing any work.
//! A missing row means no search index exists, so the hook returns without
//! scanning records, parsing the payload or touching a single index. An
//! unchanged generation reuses the cached index list of this engine.

use std::{collections::BTreeMap, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  document::{Document, FieldValue},
  engine::SearchEngine,
  error::Result,
  index::SearchIndex,
  jsondoc::{json_doc_from_raw, json_document},
  schema::OnKind,
  schema_gen,
};

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// Transactional hash-write hook.
  ///
  /// The caller owns the commit. After committing, call [`Self::flush_index`]
  /// so any pending HNSW merge becomes visible to KNN search.
  pub async fn on_hash_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_map: &BTreeMap<Box<str>, FieldValue>,
  ) -> Result<()> {
    let index_li = self.hook_index_li(txn).await?;
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc_id = index.resolve_doc_id(txn, key).await?;
      let doc = Document {
        doc_id,
        key: Box::from(key),
        field_map: field_map.clone(),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }

  /// Transactional JSON-write hook.
  ///
  /// The payload is parsed only after at least one JSON index claims the key,
  /// so a database without a matching index pays no decoding cost and accepts
  /// even a malformed payload. The caller owns the commit and then calls
  /// [`Self::flush_index`] exactly as for [`Self::on_hash_write`].
  pub async fn on_json_write(&self, txn: &mut TiKvTxn<B>, key: &[u8], raw: &[u8]) -> Result<()> {
    let index_li = self.hook_index_li(txn).await?;
    let match_li: Vec<&SearchIndex> = index_li
      .iter()
      .filter(|index| index.on() == OnKind::Json && index.schema().matches_prefix(key))
      .collect();
    if match_li.is_empty() {
      return Ok(());
    }
    let doc = json_doc_from_raw(raw)?;
    for index in match_li {
      let doc_id = index.resolve_doc_id(txn, key).await?;
      let document = json_document(index, key, doc_id, doc.as_ref())?;
      index
        .add_document(txn, &document, TimeoutBudget::empty())
        .await?;
    }
    Ok(())
  }

  /// Transactional key-delete hook.
  pub async fn on_key_delete(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<()> {
    let index_li = self.hook_index_li(txn).await?;
    for index in index_li.iter() {
      if index.schema().matches_prefix(key) {
        index.remove_key(txn, key, TimeoutBudget::empty()).await?;
      }
    }
    Ok(())
  }

  /// Index list of the current generation, rebuilt only when it changed.
  async fn hook_index_li(&self, txn: &mut TiKvTxn<B>) -> Result<Rc<Vec<SearchIndex>>> {
    let Some(generation) = schema_gen::read(txn, &self.key().schema_gen_key()).await? else {
      self.clear_index_cache();
      return Ok(Rc::new(Vec::new()));
    };
    if let Some(index_li) = self.cached_index_li(generation) {
      return Ok(index_li);
    }
    let index_li = Rc::new(self.scan_index_li(txn).await?);
    self.cache_index_li(generation, Rc::clone(&index_li));
    Ok(index_li)
  }
}
