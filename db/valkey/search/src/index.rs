//! In-memory index state projected onto versioned Valkey row keys.
//!
//! Posting entries keep term frequencies instead of positions because phrase
//! matching runs over the stored `TsVector`; numeric, tag and vector rows stay
//! in their own ordered maps so filters and KNN scans never rescan documents.

use core::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use anydb_base::{DatabaseId, IndexId, TenantId};
use anydb_fts_core::{TsVector, to_tsvector};
use anydb_valkey_store::ValkeyKeyspace;

use crate::{
  cfg::{DOC_TABLE_ID, RowScope, SearchCfg, SearchStore},
  document::{Document, FieldValue},
  error::{Error, Result},
  schema::{FieldKind, FieldSpec, IndexSchema},
  vector::{encode_vector, validate_vector},
};

/// Total order over finite `f64` values.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct OrderedF64(pub(crate) f64);

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for OrderedF64 {
  fn cmp(&self, other: &Self) -> Ordering {
    self.0.total_cmp(&other.0)
  }
}

/// Numeric field id to ordered value to document set.
pub(crate) type NumericMap = BTreeMap<u32, BTreeMap<OrderedF64, BTreeSet<u64>>>;
/// Tag field id to normalized tag to document set.
pub(crate) type TagMap = BTreeMap<u32, BTreeMap<Box<str>, BTreeSet<u64>>>;
/// Vector field id to document to dense vector.
pub(crate) type VectorMap = BTreeMap<u32, BTreeMap<u64, Box<[f32]>>>;

/// One stored document row.
#[derive(Debug, Clone)]
pub(crate) struct StoredDoc {
  pub(crate) key: Box<str>,
  pub(crate) field_map: BTreeMap<Box<str>, FieldValue>,
}

/// Inverted state of one `TEXT` field.
#[derive(Debug, Default)]
pub(crate) struct TextFieldIndex {
  pub(crate) weight: f32,
  pub(crate) posting_map: BTreeMap<Box<str>, BTreeMap<u64, u32>>,
  pub(crate) doc_vector_map: BTreeMap<u64, TsVector>,
  pub(crate) doc_len_map: BTreeMap<u64, u32>,
}

impl TextFieldIndex {
  fn new(weight: f32) -> Self {
    Self {
      weight,
      posting_map: BTreeMap::new(),
      doc_vector_map: BTreeMap::new(),
      doc_len_map: BTreeMap::new(),
    }
  }

  fn insert(&mut self, doc_id: u64, vector: TsVector) {
    let mut len = 0_u32;
    for lexeme in vector.lexeme_li() {
      let term_freq = u32::try_from(lexeme.position_cnt())
        .unwrap_or(u32::MAX)
        .max(1);
      len = len.saturating_add(term_freq);
      self
        .posting_map
        .entry(Box::from(lexeme.text()))
        .or_default()
        .insert(doc_id, term_freq);
    }
    self.doc_len_map.insert(doc_id, len);
    self.doc_vector_map.insert(doc_id, vector);
  }

  fn remove(&mut self, doc_id: u64) {
    self.doc_vector_map.remove(&doc_id);
    self.doc_len_map.remove(&doc_id);
    self.posting_map.retain(|_, doc_map| {
      doc_map.remove(&doc_id);
      !doc_map.is_empty()
    });
  }

  /// Document frequency of one exact term.
  pub(crate) fn doc_freq(&self, term: &str) -> u32 {
    self.posting_map.get(term).map_or(0, |doc_map| {
      u32::try_from(doc_map.len()).unwrap_or(u32::MAX)
    })
  }

  /// Term frequency of one term in one document.
  pub(crate) fn term_freq(&self, term: &str, doc_id: u64) -> u32 {
    self
      .posting_map
      .get(term)
      .and_then(|doc_map| doc_map.get(&doc_id))
      .copied()
      .unwrap_or(0)
  }

  /// Distinct document count and summed term frequency of every term with `prefix`.
  pub(crate) fn prefix_freq(&self, prefix: &str, doc_id: u64) -> (u32, u32) {
    let mut doc_id_set = BTreeSet::new();
    let mut term_freq = 0_u32;
    let start = Box::<str>::from(prefix);
    for (term, doc_map) in self.posting_map.range(start..) {
      if !term.starts_with(prefix) {
        break;
      }
      doc_id_set.extend(doc_map.keys().copied());
      term_freq = term_freq.saturating_add(doc_map.get(&doc_id).copied().unwrap_or(0));
    }
    let doc_freq = u32::try_from(doc_id_set.len()).unwrap_or(u32::MAX);
    (doc_freq, term_freq)
  }
}

/// One registered index with its resident search structures and row image.
#[derive(Debug)]
pub struct SearchIndex {
  pub(crate) schema: IndexSchema,
  pub(crate) cfg: SearchCfg,
  pub(crate) store: SearchStore,
  pub(crate) tenant_id: TenantId,
  pub(crate) db_id: DatabaseId,
  pub(crate) version: u64,
  pub(crate) doc_map: BTreeMap<u64, StoredDoc>,
  pub(crate) text_map: BTreeMap<u32, TextFieldIndex>,
  pub(crate) numeric_map: NumericMap,
  pub(crate) tag_map: TagMap,
  pub(crate) vector_map: VectorMap,
  pub(crate) row_map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl SearchIndex {
  /// Builds the resident structures of one schema.
  pub fn new(
    schema: IndexSchema,
    keyspace: ValkeyKeyspace,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
    index_id: u64,
  ) -> Result<Self> {
    let cfg = SearchCfg {
      phys_table_id: DOC_TABLE_ID,
      index_id: IndexId::new(index_id),
      scope_id: None,
      tokenizer: schema.tokenizer,
    };
    let store = SearchStore::new(keyspace, cfg);
    let mut text_map = BTreeMap::new();
    for (field_id, spec) in schema.text_field_li() {
      let weight = spec.kind.text_weight().unwrap_or(1.0);
      text_map.insert(field_id, TextFieldIndex::new(weight));
    }
    Ok(Self {
      schema,
      cfg,
      store,
      tenant_id,
      db_id,
      version,
      doc_map: BTreeMap::new(),
      text_map,
      numeric_map: BTreeMap::new(),
      tag_map: BTreeMap::new(),
      vector_map: BTreeMap::new(),
      row_map: BTreeMap::new(),
    })
  }

  /// Index schema.
  #[must_use]
  pub const fn schema(&self) -> &IndexSchema {
    &self.schema
  }

  /// Static identity of the posting keyspace.
  #[must_use]
  pub const fn config(&self) -> SearchCfg {
    self.cfg
  }

  /// Number of indexed documents.
  #[must_use]
  pub fn doc_cnt(&self) -> usize {
    self.doc_map.len()
  }

  /// Number of persisted row images.
  #[must_use]
  pub fn row_cnt(&self) -> usize {
    self.row_map.len()
  }

  /// Resolves one declared field.
  pub(crate) fn field(&self, name: &str) -> Result<(u32, &FieldSpec)> {
    self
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
    Ok(self.text_map.keys().copied().collect())
  }

  /// Inserts or replaces one document.
  pub fn add(&mut self, doc: Document) -> Result<()> {
    if !self.schema.prefix_li.is_empty()
      && !self
        .schema
        .prefix_li
        .iter()
        .any(|prefix| doc.key.starts_with(prefix.as_ref()))
    {
      return Err(Error::PrefixMismatch(doc.key.clone()));
    }
    let doc_id = doc.doc_id;
    let mut text_item_li = Vec::new();
    let mut numeric_item_li = Vec::new();
    let mut tag_item_li: Vec<(u32, Box<str>)> = Vec::new();
    let mut vector_item_li = Vec::new();
    for (pos, spec) in self.schema.field_li.iter().enumerate() {
      let Some(value) = doc.field_map.get(&spec.name) else {
        continue;
      };
      let field_id =
        u32::try_from(pos).map_err(|_| Error::Schema(Box::from("field id overflow")))?;
      match (&spec.kind, value) {
        (FieldKind::Text { .. }, FieldValue::Text(text)) => {
          text_item_li.push((field_id, to_tsvector(text, self.schema.tokenizer)));
        }
        (FieldKind::Tag { .. }, FieldValue::Tag(raw)) => {
          let (separator, case_sensitive) = spec
            .kind
            .tag_cfg()
            .ok_or_else(|| Error::Schema(Box::from("missing tag configuration")))?;
          for tag in raw.split(separator) {
            let tag = normalize_tag(tag, case_sensitive);
            if !tag.is_empty() {
              tag_item_li.push((field_id, tag));
            }
          }
        }
        (FieldKind::Numeric, FieldValue::Number(value)) => {
          if !value.is_finite() {
            return Err(Error::InvalidNumber(spec.name.clone()));
          }
          numeric_item_li.push((field_id, *value));
        }
        (FieldKind::Vector { dim, .. }, FieldValue::Vector(value)) => {
          validate_vector(value, *dim)?;
          vector_item_li.push((field_id, value.clone()));
        }
        (kind, _) => {
          return Err(Error::FieldType {
            field: spec.name.clone(),
            expected: kind.name(),
          });
        }
      }
    }

    // Validation above is complete, so replacing the old row cannot lose data
    // when the new values are rejected.
    self.remove(doc_id);
    let doc_row_value = encode_doc(&doc);
    let scope = RowScope::new(self.tenant_id, self.db_id, self.version);
    let mut row_item_li = Vec::new();
    for (field_id, vector) in text_item_li {
      let Some(field) = self.text_map.get_mut(&field_id) else {
        continue;
      };
      for lexeme in vector.lexeme_li() {
        let term = lexeme.text();
        let term_freq = u32::try_from(lexeme.position_cnt())
          .unwrap_or(u32::MAX)
          .max(1);
        let key = self.store.posting_key(scope, field_id, term, doc_id);
        row_item_li.push((key, term_freq.to_be_bytes().to_vec()));
      }
      field.insert(doc_id, vector);
    }
    for (field_id, value) in numeric_item_li {
      let key = self.store.numeric_key(scope, field_id, value, doc_id);
      row_item_li.push((key, Vec::new()));
      self
        .numeric_map
        .entry(field_id)
        .or_default()
        .entry(OrderedF64(value))
        .or_default()
        .insert(doc_id);
    }
    for (field_id, tag) in tag_item_li {
      let key = self.store.tag_key(scope, field_id, &tag, doc_id);
      row_item_li.push((key, Vec::new()));
      self
        .tag_map
        .entry(field_id)
        .or_default()
        .entry(tag)
        .or_default()
        .insert(doc_id);
    }
    for (field_id, value) in vector_item_li {
      let key = self.store.vector_key(scope, field_id, doc_id);
      row_item_li.push((key, encode_vector(&value)));
      self
        .vector_map
        .entry(field_id)
        .or_default()
        .insert(doc_id, value);
    }
    let doc_key = self.store.document_row_key(scope, doc_id);
    row_item_li.push((doc_key, doc_row_value));
    for (key, value) in row_item_li {
      self.row_map.insert(key, value);
    }
    self.doc_map.insert(
      doc_id,
      StoredDoc {
        key: doc.key,
        field_map: doc.field_map,
      },
    );
    Ok(())
  }

  /// Removes one document and every row it owns.
  pub fn remove(&mut self, doc_id: u64) -> bool {
    let Some(stored) = self.doc_map.remove(&doc_id) else {
      return false;
    };
    let scope = RowScope::new(self.tenant_id, self.db_id, self.version);
    let mut row_key_li = vec![self.store.document_row_key(scope, doc_id)];
    for (pos, spec) in self.schema.field_li.iter().enumerate() {
      let Ok(field_id) = u32::try_from(pos) else {
        continue;
      };
      let Some(value) = stored.field_map.get(&spec.name) else {
        continue;
      };
      match (&spec.kind, value) {
        (FieldKind::Text { .. }, FieldValue::Text(text)) => {
          if let Some(field) = self.text_map.get_mut(&field_id) {
            let vector = to_tsvector(text, self.schema.tokenizer);
            for lexeme in vector.lexeme_li() {
              row_key_li.push(
                self
                  .store
                  .posting_key(scope, field_id, lexeme.text(), doc_id),
              );
            }
            field.remove(doc_id);
          }
        }
        (FieldKind::Numeric, FieldValue::Number(value)) => {
          row_key_li.push(self.store.numeric_key(scope, field_id, *value, doc_id));
          if let Some(value_map) = self.numeric_map.get_mut(&field_id) {
            let key = OrderedF64(*value);
            if let Some(doc_set) = value_map.get_mut(&key) {
              doc_set.remove(&doc_id);
              if doc_set.is_empty() {
                value_map.remove(&key);
              }
            }
          }
        }
        (FieldKind::Tag { .. }, FieldValue::Tag(raw)) => {
          if let Some((separator, case_sensitive)) = spec.kind.tag_cfg() {
            for tag in raw.split(separator) {
              let tag = normalize_tag(tag, case_sensitive);
              if tag.is_empty() {
                continue;
              }
              row_key_li.push(self.store.tag_key(scope, field_id, &tag, doc_id));
              if let Some(tag_map) = self.tag_map.get_mut(&field_id)
                && let Some(doc_set) = tag_map.get_mut(&tag)
              {
                doc_set.remove(&doc_id);
                if doc_set.is_empty() {
                  tag_map.remove(&tag);
                }
              }
            }
          }
        }
        (FieldKind::Vector { .. }, FieldValue::Vector(_)) => {
          row_key_li.push(self.store.vector_key(scope, field_id, doc_id));
          if let Some(doc_map) = self.vector_map.get_mut(&field_id) {
            doc_map.remove(&doc_id);
          }
        }
        _ => {}
      }
    }
    for key in row_key_li {
      self.row_map.remove(&key);
    }
    true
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

/// Encodes one document row image.
fn encode_doc(doc: &Document) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&byte_len(doc.field_map.len()));
  for (name, value) in &doc.field_map {
    push_len_prefixed(&mut out, name.as_bytes());
    match value {
      FieldValue::Text(text) | FieldValue::Tag(text) => {
        out.push(b'T');
        push_len_prefixed(&mut out, text.as_bytes());
      }
      FieldValue::Number(number) => {
        out.push(b'N');
        out.extend_from_slice(&number.to_bits().to_be_bytes());
      }
      FieldValue::Vector(value) => {
        out.push(b'V');
        out.extend_from_slice(&byte_len(value.len()));
        out.extend_from_slice(&encode_vector(value));
      }
    }
  }
  out
}

fn push_len_prefixed(out: &mut Vec<u8>, value: &[u8]) {
  out.extend_from_slice(&byte_len(value.len()));
  out.extend_from_slice(value);
}

fn byte_len(value: usize) -> [u8; 8] {
  u64::try_from(value).unwrap_or(u64::MAX).to_be_bytes()
}
