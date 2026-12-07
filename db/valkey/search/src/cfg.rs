//! Search schema configuration projected onto the shared GIN key space.

use anydb_base::{DatabaseId, IndexId, KeyRange, ScopeId, TenantId};
use anydb_fts::{GinConfig, GinKeySpace, ShardedGin};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, plainto_tsquery, to_tsvector};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

use crate::error::Result;

/// Physical table id of the implicit document table behind one Valkey index.
pub const DOC_TABLE_ID: i64 = 1024;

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

  /// Physical document row key inside the Valkey keyspace.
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
}
