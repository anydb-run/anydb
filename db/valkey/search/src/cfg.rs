//! Search schema configuration projected onto the shared GIN key space.

use anydb_base::{DatabaseId, IndexId, KeyRange, ScopeId, TenantId};
use anydb_fts::{GinConfig, GinKeySpace, ShardedGin};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, plainto_tsquery, to_tsvector};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

use crate::error::Result;

/// Physical table id of the implicit document table behind one Valkey index.
pub const DOC_TABLE_ID: i64 = 1024;

/// Row tag of one stored document payload.
pub const ROW_DOC: u8 = b'D';
/// Row tag of one inverted posting list entry.
pub const ROW_POSTING: u8 = b'P';
/// Row tag of one numeric ordering entry.
pub const ROW_NUMERIC: u8 = b'N';
/// Row tag of one tag membership entry.
pub const ROW_TAG: u8 = b'T';
/// Row tag of one vector payload.
pub const ROW_VECTOR: u8 = b'V';

/// Tenant, database and container version owning one index row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowScope {
  /// Tenant id.
  pub tenant_id: TenantId,
  /// Database id.
  pub db_id: DatabaseId,
  /// Container version.
  pub version: u64,
}

impl RowScope {
  /// Builds one row scope.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
    }
  }
}

/// Static identity and tokenizer of one `FT.CREATE` index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchCfg {
  /// Physical table id owning the posting lists.
  pub phys_table_id: i64,
  /// Index identifier.
  pub index_id: IndexId,
  /// Optional Mode A scope.
  pub scope_id: Option<ScopeId>,
  /// Multilingual tokenizer.
  pub tokenizer: TsConfig,
}

impl Default for SearchCfg {
  fn default() -> Self {
    Self {
      phys_table_id: DOC_TABLE_ID,
      index_id: IndexId::new(0),
      scope_id: None,
      tokenizer: TsConfig::Simple,
    }
  }
}

impl SearchCfg {
  /// Projects the configuration onto the shared GIN engine.
  #[inline]
  #[must_use]
  pub const fn gin_config(self) -> GinConfig {
    GinConfig::new(self.phys_table_id, self.index_id, self.scope_id).with_tokenizer(self.tokenizer)
  }
}

/// Tokenizes one document under `cfg`.
#[inline]
#[must_use]
pub fn document_vector(text: &str, cfg: SearchCfg) -> TsVector {
  to_tsvector(text, cfg.tokenizer)
}

/// Parses one plain `FT.SEARCH` query under `cfg`.
pub fn parse_query(raw: &str, cfg: SearchCfg) -> Result<TsQuery> {
  Ok(plainto_tsquery(raw, cfg.tokenizer))
}

/// Document and posting-list keys of one Valkey Search index.
#[derive(Debug, Clone)]
pub struct SearchStore {
  keyspace: ValkeyKeyspace,
  cfg: SearchCfg,
}

impl SearchStore {
  /// Binds one index to the Valkey keyspace.
  #[inline]
  #[must_use]
  pub const fn new(keyspace: ValkeyKeyspace, cfg: SearchCfg) -> Self {
    Self { keyspace, cfg }
  }

  /// Index configuration.
  #[inline]
  #[must_use]
  pub const fn config(&self) -> SearchCfg {
    self.cfg
  }

  /// Shared GIN key space of the posting lists.
  pub fn key_space(&self) -> Result<GinKeySpace> {
    Ok(GinKeySpace::new(self.cfg.gin_config())?)
  }

  /// Stateless GIN operator of this index.
  pub fn operator(&self) -> Result<ShardedGin> {
    Ok(ShardedGin::new(self.cfg.gin_config())?)
  }

  /// Range covering every compressed posting-list shard.
  pub fn chunk_range(&self) -> Result<KeyRange> {
    Ok(self.operator()?.chunk_range())
  }

  /// Unscoped document key inside the Valkey keyspace.
  ///
  /// The resident row mirror uses [`Self::document_row_key`] instead, which
  /// also embeds the index id so two indexes cannot share a document row.
  #[must_use]
  pub fn document_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    version: u64,
    doc_id: u64,
  ) -> Vec<u8> {
    self.keyspace.pack(&sub_key(
      tenant_id,
      db_id,
      version,
      SubTag::Index,
      &doc_id.to_be_bytes(),
    ))
  }

  /// Index-scoped document row used by the resident storage mirror.
  #[must_use]
  pub fn document_row_key(&self, scope: RowScope, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 8 + 8);
    payload.push(ROW_DOC);
    push_index_id(&mut payload, self.cfg.index_id);
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.row_key(scope, &payload)
  }

  /// Posting-list row of one `(field, term, doc)` triple.
  #[must_use]
  pub fn posting_key(&self, scope: RowScope, field_id: u32, term: &str, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 8 + 4 + 8 + term.len() + 8);
    payload.push(ROW_POSTING);
    push_index_id(&mut payload, self.cfg.index_id);
    payload.extend_from_slice(&field_id.to_be_bytes());
    push_len_prefixed(&mut payload, term.as_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.row_key(scope, &payload)
  }

  /// Unique numeric row of one `(field, value, doc)` triple.
  ///
  /// The bit pattern is an identity key, not a lexicographic encoding; ordered
  /// value scans use the resident numeric map.
  #[must_use]
  pub fn numeric_key(&self, scope: RowScope, field_id: u32, value: f64, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 8 + 4 + 8 + 8);
    payload.push(ROW_NUMERIC);
    push_index_id(&mut payload, self.cfg.index_id);
    payload.extend_from_slice(&field_id.to_be_bytes());
    payload.extend_from_slice(&value.to_bits().to_be_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.row_key(scope, &payload)
  }

  /// Tag membership row of one `(field, tag, doc)` triple.
  #[must_use]
  pub fn tag_key(&self, scope: RowScope, field_id: u32, tag: &str, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 8 + 4 + 8 + tag.len() + 8);
    payload.push(ROW_TAG);
    push_index_id(&mut payload, self.cfg.index_id);
    payload.extend_from_slice(&field_id.to_be_bytes());
    push_len_prefixed(&mut payload, tag.as_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.row_key(scope, &payload)
  }

  /// Vector payload row of one `(field, doc)` pair.
  #[must_use]
  pub fn vector_key(&self, scope: RowScope, field_id: u32, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 8 + 4 + 8);
    payload.push(ROW_VECTOR);
    push_index_id(&mut payload, self.cfg.index_id);
    payload.extend_from_slice(&field_id.to_be_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.row_key(scope, &payload)
  }

  /// Packs one logical row payload inside the versioned keyspace.
  fn row_key(&self, scope: RowScope, payload: &[u8]) -> Vec<u8> {
    self.keyspace.pack(&sub_key(
      scope.tenant_id,
      scope.db_id,
      scope.version,
      SubTag::Index,
      payload,
    ))
  }
}

/// Appends the owning index id so two indexes never share a physical row.
#[inline]
fn push_index_id(out: &mut Vec<u8>, index_id: IndexId) {
  out.extend_from_slice(&index_id.get().to_be_bytes());
}

/// Appends one length-prefixed byte string to a row key payload.
#[inline]
fn push_len_prefixed(out: &mut Vec<u8>, value: &[u8]) {
  let len = u64::try_from(value.len()).unwrap_or(u64::MAX);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(value);
}
