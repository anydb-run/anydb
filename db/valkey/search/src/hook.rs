//! Transactional write hooks shared by Hash and JSON mutations.
//!
//! Every hook reads the per-database `schema_gen` row before doing any work.
//! A missing row means no search index exists, so the hook returns without
//! scanning records, parsing the payload or touching a single index. An
//! unchanged generation reuses the cached index list of this engine.
//!
//! Each hook returns the names of every matched index that declares a vector
//! field. The caller commits the transaction and then flushes exactly those
//! indexes, so the pending HNSW merges of a second or third index are never
//! missed.

use core::{mem::size_of, str};
use std::{collections::BTreeMap, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  document::{Document, FieldValue},
  engine::SearchEngine,
  error::Result,
  index::SearchIndex,
  jsondoc::{json_doc_from_raw, json_document},
  schema::{FieldKind, FieldSource, OnKind},
  schema_gen,
};

/// Index kinds claiming one document key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexClaim {
  /// A Hash index claims the key.
  pub hash: bool,
  /// A JSON index claims the key.
  pub json: bool,
}

impl IndexClaim {
  /// Whether no registered index claims the key.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    !self.hash && !self.json
  }
}

/// Encoded width of one `FLOAT32` vector element.
const F32_BYTES: usize = size_of::<f32>();

/// One raw binary hash field and its value.
pub type RawHashField = (Vec<u8>, Vec<u8>);

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// Transactional hash-write hook over already typed field values.
  ///
  /// The caller owns the commit. After committing, flush every returned index
  /// so any pending HNSW merge becomes visible to KNN search.
  pub async fn on_hash_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_map: &BTreeMap<Box<str>, FieldValue>,
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc = Document {
        doc_id: index.resolve_doc_id(txn, key).await?,
        key: Box::from(key),
        field_map: field_map.clone(),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Transactional hash-write hook over raw binary field bytes.
  ///
  /// Every matched index decodes the fields through its own schema, so a field
  /// that one index stores as text can still be a `dim * 4` byte little-endian
  /// `FLOAT32` vector for another index. A value that does not decode for one
  /// schema is skipped for that index only.
  pub async fn on_hash_raw_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_li: &[RawHashField],
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc = Document {
        doc_id: index.resolve_doc_id(txn, key).await?,
        key: Box::from(key),
        field_map: raw_hash_field_map(index, field_li),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Transactional JSON-write hook.
  ///
  /// The payload is parsed only after at least one JSON index claims the key,
  /// so a database without a matching index pays no decoding cost and accepts
  /// even a malformed payload. The caller owns the commit and then flushes
  /// every returned index.
  pub async fn on_json_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    raw: &[u8],
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let match_li: Vec<&SearchIndex> = index_li
      .iter()
      .filter(|index| index.on() == OnKind::Json && index.schema().matches_prefix(key))
      .collect();
    if match_li.is_empty() {
      return Ok(Vec::new());
    }
    let doc = json_doc_from_raw(raw)?;
    let mut flush_li = Vec::new();
    for index in match_li {
      let doc_id = index.resolve_doc_id(txn, key).await?;
      let document = json_document(index, key, doc_id, doc.as_ref())?;
      index
        .add_document(txn, &document, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Transactional key-delete hook.
  ///
  /// A key that no index ever stored changes no row and is not reported, so the
  /// caller can drop a read-only transaction without a primary key.
  pub async fn on_key_delete(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<Vec<Box<str>>> {
    self.on_key_delete_filter(txn, key, None).await
  }

  /// Transactional key-delete hook restricted to one document kind.
  ///
  /// A Hash write only has to remove the JSON document previously stored under
  /// the same key, and a JSON write only the Hash document. Keeping the index
  /// of the kind being written out of this removal avoids deleting and
  /// rewriting the same rows inside one transaction.
  pub async fn on_key_delete_kind(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    on: OnKind,
  ) -> Result<Vec<Box<str>>> {
    self.on_key_delete_filter(txn, key, Some(on)).await
  }

  /// Removes `key` from every matching index of `filter`, or of both kinds.
  async fn on_key_delete_filter(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    filter: Option<OnKind>,
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if filter.is_some_and(|on| index.on() != on) || !index.schema().matches_prefix(key) {
        continue;
      }
      if index.remove_key(txn, key, TimeoutBudget::empty()).await? {
        push_flush_name(index, &mut flush_li);
      }
    }
    Ok(flush_li)
  }

  /// Index kinds claiming `key`, reusing the cached generation.
  ///
  /// A database without any index answers with one point read, and a write
  /// whose kind no index claims never reads the container payload.
  pub async fn claim_key(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<IndexClaim> {
    let mut claim = IndexClaim::default();
    for index in self.hook_index_li(txn).await?.iter() {
      if !index.schema().matches_prefix(key) {
        continue;
      }
      match index.on() {
        OnKind::Hash => claim.hash = true,
        OnKind::Json => claim.json = true,
      }
    }
    Ok(claim)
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

/// Records one index name when its schema declares a vector field.
fn push_flush_name(index: &SearchIndex, flush_li: &mut Vec<Box<str>>) {
  if index
    .schema()
    .field_li
    .iter()
    .any(|spec| matches!(spec.kind, FieldKind::Vector { .. }))
  {
    flush_li.push(index.schema().name.clone());
  }
}

/// Projects raw hash field bytes onto the schema of one index.
///
/// Unknown fields stay as UTF-8 text for `RETURN`, mirroring a typed document
/// that carries every stored field. A value that does not decode for its
/// declared type is skipped for this index only.
fn raw_hash_field_map(
  index: &SearchIndex,
  field_li: &[RawHashField],
) -> BTreeMap<Box<str>, FieldValue> {
  let schema = index.schema();
  let mut map = BTreeMap::new();
  for (field, raw) in field_li {
    let Ok(name) = str::from_utf8(field) else {
      continue;
    };
    let mut matched = false;
    // Several attributes may read one source field under distinct aliases, so
    // every declaration whose source name matches receives the typed value.
    for spec in &schema.field_li {
      let source_match = match &spec.source {
        FieldSource::Key(key) => key.as_ref() == name,
        FieldSource::Json(_) => false,
      };
      if !source_match {
        continue;
      }
      matched = true;
      if let Some(value) = raw_field_value(&spec.kind, raw) {
        map.insert(spec.name.clone(), value);
      }
    }
    if !matched && let Ok(text) = str::from_utf8(raw) {
      map.insert(Box::from(name), FieldValue::Text(Box::from(text)));
    }
  }
  map
}

/// Decodes one raw hash value according to its declared field kind.
fn raw_field_value(kind: &FieldKind, raw: &[u8]) -> Option<FieldValue> {
  match kind {
    FieldKind::Text { .. } => str::from_utf8(raw)
      .ok()
      .map(|text| FieldValue::Text(Box::from(text))),
    FieldKind::Tag { .. } => str::from_utf8(raw)
      .ok()
      .map(|text| FieldValue::Tag(Box::from(text))),
    FieldKind::Numeric => str::from_utf8(raw)
      .ok()?
      .parse::<f64>()
      .ok()
      .filter(|value| value.is_finite())
      .map(FieldValue::Number),
    FieldKind::Vector { dim, .. } => raw_vector(raw, *dim).map(FieldValue::Vector),
  }
}

/// Decodes one `dim * 4` byte little-endian `FLOAT32` vector.
fn raw_vector(raw: &[u8], dim: usize) -> Option<Box<[f32]>> {
  if raw.len() != dim.checked_mul(F32_BYTES)? {
    return None;
  }
  let mut out = Vec::with_capacity(dim);
  let (chunk_li, rest) = raw.as_chunks::<F32_BYTES>();
  if !rest.is_empty() {
    return None;
  }
  for chunk in chunk_li {
    let value = f32::from_le_bytes(*chunk);
    if !value.is_finite() {
      return None;
    }
    out.push(value);
  }
  Some(out.into_boxed_slice())
}
