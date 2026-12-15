//! Stateless index maintenance over persisted GIN and HNSW key spaces.
//!
//! Every mutation is planned against one `TiKvTxn`: the old document row is
//! read inside the transaction, the posting rows are replaced in place and the
//! statistics rows are adjusted by the same delta. No document map, posting
//! map or vector map is ever resident, so any node can serve the next query.

use anydb_base::{IndexId, TimeoutBudget, cpu};
use anydb_fts::{GinDocKey, GinWriteKey, ShardedGin};
use anydb_fts_core::to_tsvector;
use anydb_index::{
  Handle, KvHnsw, KvHnswIndex, META_TAG, VECTOR_TAG, encode_vector as encode_hnsw_vector,
};
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::zset_sortable_encode;

use crate::{
  cfg::{LOGICAL_TABLE_ID, SearchCfg},
  codec::norm_float,
  document::{Document, FieldValue},
  error::{Error, Result},
  key::ValkeySearchKey,
  record::{FieldStat, IndexRecord, StoredDoc, decode_stat, encode_stat},
  schema::{FieldKind, FieldSpec, IndexSchema, OnKind},
  store::{FixedDocAlloc, TxnGinStore, batch_get_chunk},
  vector::{VectorAlgo, validate_vector},
};

/// One index definition bound to its versioned key space.
#[derive(Debug, Clone)]
pub struct SearchIndex {
  record: IndexRecord,
  /// Data key layout under `v{tid}{did}V{index_version}`.
  data_key: ValkeySearchKey,
}

impl SearchIndex {
  /// Binds one persisted definition to a keyspace scope.
  #[inline]
  #[must_use]
  pub fn new(record: IndexRecord, key: ValkeySearchKey) -> Self {
    let data_key = key.with_version(record.index_version);
    Self { record, data_key }
  }

  /// Persisted definition.
  #[inline]
  #[must_use]
  pub const fn record(&self) -> &IndexRecord {
    &self.record
  }

  /// Declared schema.
  #[inline]
  #[must_use]
  pub const fn schema(&self) -> &IndexSchema {
    &self.record.schema
  }

  /// Cluster-unique index id.
  #[inline]
  #[must_use]
  pub const fn index_id(&self) -> u64 {
    self.record.index_id
  }

  /// Versioned container owning every data row of this index.
  #[inline]
  #[must_use]
  pub const fn index_version(&self) -> u64 {
    self.record.index_version
  }

  /// Claimed document representation.
  #[inline]
  #[must_use]
  pub const fn on(&self) -> OnKind {
    self.record.schema.on
  }

  /// Versioned key layout of every data row.
  #[inline]
  #[must_use]
  pub const fn key(&self) -> &ValkeySearchKey {
    &self.data_key
  }

  /// Logical GIN prefix of one text field.
  #[must_use]
  pub fn text_prefix(&self, field_id: u32) -> Vec<u8> {
    self.data_key.text_prefix(field_id)
  }

  /// Logical HNSW prefix of one vector field.
  #[must_use]
  pub fn vector_prefix(&self, field_id: u32) -> Vec<u8> {
    self.data_key.vector_prefix(field_id)
  }

  /// Persisted graph metadata row of one vector field.
  #[must_use]
  pub fn graph_meta_key(&self, field_id: u32) -> Vec<u8> {
    let mut key = self.vector_prefix(field_id);
    key.push(META_TAG);
    key
  }

  /// Prefix covering every persisted vector payload row of one field.
  #[must_use]
  pub fn vector_tag_prefix(&self, field_id: u32) -> Vec<u8> {
    let mut prefix = self.vector_prefix(field_id);
    prefix.push(VECTOR_TAG);
    prefix
  }

  /// Persisted vector payload row of one document node.
  #[must_use]
  pub fn vector_key(&self, field_id: u32, node_id: u64) -> Vec<u8> {
    let mut key = self.vector_tag_prefix(field_id);
    key.extend_from_slice(&KvHnsw::scatter(node_id).to_be_bytes());
    key
  }

  /// Resolves one declared field.
  pub(crate) fn field(&self, name: &str) -> Result<(u32, &FieldSpec)> {
    self
      .record
      .schema
      .field(name)
      .ok_or_else(|| Error::UnknownField(Box::from(name)))
  }

  /// Resolves a text field, or every text field when no scope is given.
  pub(crate) fn text_field_id_li(&self, field: Option<&str>) -> Result<Vec<u32>> {
    if let Some(name) = field {
      let (field_id, spec) = self.field(name)?;
      if !matches!(spec.kind, FieldKind::Text { .. }) {
        return Err(Error::FieldType {
          field: Box::from(name),
          expected: "TEXT",
        });
      }
      return Ok(vec![field_id]);
    }
    Ok(
      self
        .record
        .schema
        .text_field_li()
        .map(|(id, _)| id)
        .collect(),
    )
  }

  /// GIN operator of one text field.
  pub(crate) fn gin(&self, field_id: u32, spec: &FieldSpec) -> Result<ShardedGin> {
    let cfg = SearchCfg::new(spec.tokenizer(self.record.schema.tokenizer));
    cfg.gin(self.text_prefix(field_id))
  }

  /// Persisted HNSW index of one vector field.
  pub(crate) fn hnsw<B: KvClient + Clone + 'static>(
    &self,
    field_id: u32,
    spec: &FieldSpec,
    backend: B,
    cap: usize,
  ) -> Result<KvHnswIndex<B>> {
    let FieldKind::Vector {
      metric,
      m,
      ef_construction,
      ..
    } = &spec.kind
    else {
      return Err(Error::FieldType {
        field: spec.name.clone(),
        expected: "VECTOR",
      });
    };
    let graph = KvHnsw {
      phys_table_id: LOGICAL_TABLE_ID,
      index_id: IndexId::new(0),
      scope_id: None,
    };
    Ok(
      KvHnswIndex::new(backend, graph, *metric, cap)?
        .with_logical_prefix(self.vector_prefix(field_id))?
        .with_hnsw_params(*m, *ef_construction),
    )
  }

  /// Reads one stored document row.
  pub(crate) async fn read_doc<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
    node_id: u64,
  ) -> Result<Option<StoredDoc>> {
    let Some(raw) = txn
      .get(&self.data_key.doc_key(self.record.index_id, node_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(StoredDoc::decode(&raw)?))
  }

  /// Reads the internal node mapped to one binary-safe key.
  pub(crate) async fn node_of_key<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
  ) -> Result<Option<u64>> {
    let mapping = self.data_key.by_key_key(self.record.index_id, key)?;
    match txn.get(&mapping).await? {
      Some(raw) => Ok(Some(node_of(&raw)?)),
      None => Ok(None),
    }
  }

  /// Reads the internal nodes mapped to a batch of binary-safe keys.
  ///
  /// One `BatchGet` resolves every `INKEYS` restriction, so a selective query
  /// never pays one round trip per requested key.
  pub(crate) async fn nodes_of_key_li<B: KvClient + Clone + 'static, K: AsRef<[u8]>>(
    &self,
    txn: &mut TiKvTxn<B>,
    key_li: &[K],
  ) -> Result<Vec<Option<u64>>> {
    let map_li: Vec<Vec<u8>> = key_li
      .iter()
      .map(|key| self.data_key.by_key_key(self.record.index_id, key.as_ref()))
      .collect::<Result<_>>()?;
    let raw_li = batch_get_chunk(txn, &map_li).await?;
    raw_li
      .into_iter()
      .map(|raw| raw.map(|raw| node_of(&raw)).transpose())
      .collect()
  }

  /// Reads the internal node mapped to one stable document number.
  pub(crate) async fn node_of_id<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
    doc_id: u64,
  ) -> Result<Option<u64>> {
    match txn
      .get(&self.data_key.by_id_key(self.record.index_id, doc_id))
      .await?
    {
      Some(raw) => Ok(Some(node_of(&raw)?)),
      None => Ok(None),
    }
  }

  /// Returns the stable document number bound to `key`, or reserves a free one.
  ///
  /// A brand-new key receives the transaction timestamp, probed forward until
  /// no other document owns that number. The probe reads the transaction
  /// buffer, so keys written together in one transaction still get distinct
  /// numbers.
  pub(crate) async fn resolve_doc_id<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
  ) -> Result<u64> {
    if let Some(node_id) = self.node_of_key(txn, key).await? {
      let stored = self
        .read_doc(txn, node_id)
        .await?
        .ok_or_else(|| Error::Corrupt(Box::from("key mapping points to a missing row")))?;
      return Ok(stored.doc_id);
    }
    let mut doc_id = txn.start_ts();
    while let Some(node_id) = self.node_of_id(txn, doc_id).await? {
      cpu::checkpoint()?;
      self
        .read_doc(txn, node_id)
        .await?
        .ok_or_else(|| Error::Corrupt(Box::from("number mapping points to a missing row")))?;
      doc_id = doc_id
        .checked_add(1)
        .ok_or_else(|| Error::Corrupt(Box::from("document number overflow")))?;
    }
    Ok(doc_id)
  }

  /// Inserts or replaces one document inside `txn`.
  pub async fn add_document<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc: &Document,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.record.schema.matches_prefix(&doc.key) {
      return Err(Error::PrefixMismatch(
        String::from_utf8_lossy(&doc.key)
          .into_owned()
          .into_boxed_str(),
      ));
    }
    let old_key_node = self.node_of_key(txn, &doc.key).await?;
    let old_id_node = self.node_of_id(txn, doc.doc_id).await?;
    // A number already bound to a different key must never wipe that
    // document. Rejecting the write keeps both keys intact.
    if let Some(node) = old_id_node {
      let stored = self
        .read_doc(txn, node)
        .await?
        .ok_or_else(|| Error::Corrupt(Box::from("number mapping points to a missing row")))?;
      if stored.key.as_ref() != doc.key.as_ref() {
        return Err(Error::DuplicateDocId(doc.doc_id));
      }
    }
    let mut old_li = Vec::new();
    if let Some(node) = old_key_node {
      let stored = self
        .read_doc(txn, node)
        .await?
        .ok_or_else(|| Error::Corrupt(Box::from("key mapping points to a missing row")))?;
      old_li.push((stored, node));
    }
    if let Some(node) = old_id_node
      && old_key_node != Some(node)
    {
      let stored = self
        .read_doc(txn, node)
        .await?
        .ok_or_else(|| Error::Corrupt(Box::from("number mapping points to a missing row")))?;
      old_li.push((stored, node));
    }
    let node_id = txn.client().tso().await?;
    for (old, old_node) in &old_li {
      self.remove_posting(txn, old, *old_node, budget).await?;
      // Drop the previous row and both mappings before the replacement is
      // written, so an updated key never leaves an orphan document visible to
      // `*` or `NOT` scans.
      txn.delete(&self.data_key.doc_key(self.record.index_id, *old_node))?;
      txn.delete(&self.data_key.by_key_key(self.record.index_id, &old.key)?)?;
      txn.delete(&self.data_key.by_id_key(self.record.index_id, old.doc_id))?;
    }
    let new_doc = StoredDoc {
      doc_id: doc.doc_id,
      key: doc.key.clone(),
      field_map: doc.field_map.clone(),
    };
    self.write_posting(txn, &new_doc, node_id, budget).await?;
    let raw = new_doc.encode()?;
    txn.put(&self.data_key.doc_key(self.record.index_id, node_id), &raw)?;
    txn.put(
      &self.data_key.by_key_key(self.record.index_id, &doc.key)?,
      &node_id.to_be_bytes(),
    )?;
    txn.put(
      &self.data_key.by_id_key(self.record.index_id, doc.doc_id),
      &node_id.to_be_bytes(),
    )?;
    let old_doc_li: Vec<StoredDoc> = old_li.into_iter().map(|(doc, _)| doc).collect();
    self
      .bump_stat(txn, &old_doc_li, Some(&new_doc), budget)
      .await?;
    Ok(())
  }

  /// Removes one document by stable document number inside `txn`.
  pub async fn remove_document<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc_id: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(node_id) = self.node_of_id(txn, doc_id).await? else {
      return Ok(false);
    };
    self.remove_node(txn, node_id, budget).await?;
    Ok(true)
  }

  /// Removes one document by binary-safe key inside `txn`.
  pub async fn remove_key<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(node_id) = self.node_of_key(txn, key).await? else {
      return Ok(false);
    };
    self.remove_node(txn, node_id, budget).await?;
    Ok(true)
  }

  /// Removes one internal node and every row it owns.
  async fn remove_node<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let stored = self
      .read_doc(txn, node_id)
      .await?
      .ok_or_else(|| Error::Corrupt(Box::from("document row is missing")))?;
    self.remove_posting(txn, &stored, node_id, budget).await?;
    txn.delete(&self.data_key.doc_key(self.record.index_id, node_id))?;
    if self.node_of_key(txn, &stored.key).await? == Some(node_id) {
      txn.delete(
        &self
          .data_key
          .by_key_key(self.record.index_id, &stored.key)?,
      )?;
    }
    if self.node_of_id(txn, stored.doc_id).await? == Some(node_id) {
      txn.delete(&self.data_key.by_id_key(self.record.index_id, stored.doc_id))?;
    }
    self.bump_stat(txn, &[stored], None, budget).await?;
    Ok(())
  }

  /// Writes text, numeric, tag and vector postings of one document.
  async fn write_posting<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc: &StoredDoc,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let handle = Handle::Common(doc.key.to_vec());
    let scope = self.data_key.scope();
    let write = GinWriteKey::new(
      GinDocKey::new(scope.org_id, scope.phys_db.database()),
      0,
      budget,
    );
    for (field_id, spec) in self.record.schema.field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      let Some(value) = doc.field_map.get(&spec.name) else {
        continue;
      };
      match (&spec.kind, value) {
        (FieldKind::Text { .. }, FieldValue::Text(text)) => {
          if spec.no_index {
            continue;
          }
          let gin = self.gin(field_id, spec)?;
          let mut store = TxnGinStore::new(txn);
          gin
            .insert_text(&mut store, &FixedDocAlloc(node_id), write, &handle, text)
            .await?;
        }
        (FieldKind::Numeric, FieldValue::Number(value)) => {
          if !value.is_finite() {
            return Err(Error::InvalidNumber(spec.name.clone()));
          }
          if spec.no_index {
            continue;
          }
          let sortable = zset_sortable_encode(norm_float(*value));
          let key = self
            .data_key
            .numeric_key(self.record.index_id, field_id, sortable, node_id);
          txn.put(&key, &[])?;
        }
        (FieldKind::Tag { .. }, FieldValue::Tag(raw)) => {
          if spec.no_index {
            continue;
          }
          let (separator, case_sensitive) = spec
            .kind
            .tag_cfg()
            .ok_or_else(|| Error::Schema(Box::from("missing tag configuration")))?;
          for tag in raw.split(separator) {
            cpu::checkpoint()?;
            let tag = normalize_tag(tag, case_sensitive);
            if tag.is_empty() {
              continue;
            }
            let key =
              self
                .data_key
                .tag_key(self.record.index_id, field_id, tag.as_bytes(), node_id)?;
            txn.put(&key, &[])?;
          }
        }
        (FieldKind::Vector { algo, dim, .. }, FieldValue::Vector(value)) => {
          validate_vector(value, *dim)?;
          match algo {
            VectorAlgo::Flat => {
              txn.put(
                &self.vector_key(field_id, node_id),
                &encode_hnsw_vector(value)?,
              )?;
            }
            VectorAlgo::Hnsw => {
              let mut hnsw = self.hnsw(field_id, spec, txn.client().clone(), 256)?;
              hnsw
                .put_node_in_txn(txn, node_id, value, &[], budget)
                .await?;
              hnsw.enqueue_in_txn(txn, node_id)?;
            }
          }
        }
        (kind, _) => {
          return Err(Error::FieldType {
            field: spec.name.clone(),
            expected: kind.name(),
          });
        }
      }
    }
    Ok(())
  }

  /// Removes every posting owned by one stored document.
  ///
  /// GIN removes the text postings through its per-field document handle, so a
  /// delete touches one handle row per field instead of every vocabulary term.
  async fn remove_posting<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    doc: &StoredDoc,
    node_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let handle = Handle::Common(doc.key.to_vec());
    for (field_id, spec) in self.record.schema.field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      match &spec.kind {
        FieldKind::Text { .. } => {
          if spec.no_index || !doc.field_map.contains_key(&spec.name) {
            continue;
          }
          let gin = self.gin(field_id, spec)?;
          let mut store = TxnGinStore::new(txn);
          gin.delete(&mut store, &handle, budget).await?;
        }
        FieldKind::Numeric => {
          let Some(FieldValue::Number(value)) = doc.field_map.get(&spec.name) else {
            continue;
          };
          if spec.no_index {
            continue;
          }
          let sortable = zset_sortable_encode(norm_float(*value));
          let key = self
            .data_key
            .numeric_key(self.record.index_id, field_id, sortable, node_id);
          txn.delete(&key)?;
        }
        FieldKind::Tag { .. } => {
          let Some(FieldValue::Tag(raw)) = doc.field_map.get(&spec.name) else {
            continue;
          };
          if spec.no_index {
            continue;
          }
          if let Some((separator, case_sensitive)) = spec.kind.tag_cfg() {
            for tag in raw.split(separator) {
              cpu::checkpoint()?;
              let tag = normalize_tag(tag, case_sensitive);
              if tag.is_empty() {
                continue;
              }
              let key =
                self
                  .data_key
                  .tag_key(self.record.index_id, field_id, tag.as_bytes(), node_id)?;
              txn.delete(&key)?;
            }
          }
        }
        FieldKind::Vector { algo, .. } => {
          if !doc.field_map.contains_key(&spec.name) {
            continue;
          }
          match algo {
            VectorAlgo::Flat => {
              txn.delete(&self.vector_key(field_id, node_id))?;
            }
            VectorAlgo::Hnsw => {
              let mut hnsw = self.hnsw(field_id, spec, txn.client().clone(), 64)?;
              hnsw.mark_tombstone_in_txn(txn, node_id)?;
            }
          }
        }
      }
    }
    Ok(())
  }

  /// Applies one statistics delta for the text and vector fields of `old_li` and `new_doc`.
  async fn bump_stat<B: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<B>,
    old_li: &[StoredDoc],
    new_doc: Option<&StoredDoc>,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    let global_key = self.data_key.stat_key(self.record.index_id);
    let (mut doc_cnt, _) = read_stat(txn, &global_key).await?;
    let add_cnt = u64::from(new_doc.is_some());
    let remove_cnt = old_li.len() as u64;
    doc_cnt = doc_cnt.saturating_add(add_cnt).saturating_sub(remove_cnt);
    txn.put(&global_key, &encode_stat(doc_cnt, 0))?;
    for (field_id, spec) in self.record.schema.field_li.iter().enumerate() {
      cpu::checkpoint()?;
      let field_id =
        u32::try_from(field_id).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      match &spec.kind {
        FieldKind::Text { .. } => {
          if spec.no_index {
            continue;
          }
          let stat_key = self.data_key.field_stat_key(self.record.index_id, field_id);
          let mut field_stat = read_field_stat(txn, &stat_key).await?;
          for old in old_li {
            cpu::checkpoint()?;
            if let Some(FieldValue::Text(text)) = old.field_map.get(&spec.name) {
              let len = field_len(text, spec.tokenizer(self.record.schema.tokenizer));
              field_stat.doc_cnt = field_stat.doc_cnt.saturating_sub(1);
              field_stat.total_len = field_stat.total_len.saturating_sub(len);
            }
          }
          if let Some(doc) = new_doc
            && let Some(FieldValue::Text(text)) = doc.field_map.get(&spec.name)
          {
            let len = field_len(text, spec.tokenizer(self.record.schema.tokenizer));
            field_stat.doc_cnt = field_stat.doc_cnt.saturating_add(1);
            field_stat.total_len = field_stat.total_len.saturating_add(len);
          }
          txn.put(
            &stat_key,
            &encode_stat(field_stat.doc_cnt, field_stat.total_len),
          )?;
        }
        FieldKind::Vector { .. } => {
          let stat_key = self.data_key.field_stat_key(self.record.index_id, field_id);
          let mut field_stat = read_field_stat(txn, &stat_key).await?;
          for old in old_li {
            cpu::checkpoint()?;
            if matches!(old.field_map.get(&spec.name), Some(FieldValue::Vector(_))) {
              field_stat.doc_cnt = field_stat.doc_cnt.saturating_sub(1);
            }
          }
          if let Some(doc) = new_doc
            && matches!(doc.field_map.get(&spec.name), Some(FieldValue::Vector(_)))
          {
            field_stat.doc_cnt = field_stat.doc_cnt.saturating_add(1);
          }
          txn.put(
            &stat_key,
            &encode_stat(field_stat.doc_cnt, field_stat.total_len),
          )?;
        }
        FieldKind::Tag { .. } | FieldKind::Numeric => {}
      }
    }
    Ok(())
  }

  /// Index-wide statistics.
  pub async fn index_stat<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
  ) -> Result<(u64, u64)> {
    read_stat(txn, &self.data_key.stat_key(self.record.index_id)).await
  }

  /// Statistics of one text field.
  pub async fn field_stat<B: KvClient + Clone + 'static>(
    &self,
    txn: &TiKvTxn<B>,
    field_id: u32,
  ) -> Result<FieldStat> {
    read_field_stat(
      txn,
      &self.data_key.field_stat_key(self.record.index_id, field_id),
    )
    .await
  }
}

/// Normalizes one tag according to case sensitivity.
pub(crate) fn normalize_tag(raw: &str, case_sensitive: bool) -> Box<str> {
  let tag = raw.trim();
  if case_sensitive {
    Box::from(tag)
  } else {
    Box::from(tag.to_lowercase())
  }
}

/// Decodes one internal node identifier.
fn node_of(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("node mapping width")))?;
  Ok(u64::from_be_bytes(bytes))
}

/// Token count of one text field.
fn field_len(text: &str, cfg: anydb_fts_core::TsConfig) -> u64 {
  to_tsvector(text, cfg)
    .lexeme_li()
    .iter()
    .map(|lexeme| (lexeme.position_cnt() as u64).max(1))
    .sum()
}

async fn read_stat<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<(u64, u64)> {
  match txn.get(key).await? {
    Some(raw) => decode_stat(&raw),
    None => Ok((0, 0)),
  }
}

async fn read_field_stat<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<FieldStat> {
  let (doc_cnt, total_len) = read_stat(txn, key).await?;
  Ok(FieldStat { doc_cnt, total_len })
}
