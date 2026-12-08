//! Search configuration projected onto the shared GIN and HNSW key spaces.

use anydb_base::{IndexId, ScopeId};
use anydb_fts::{GinConfig, ShardedGin};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, plainto_tsquery, to_tsvector};
use anydb_index::KvHnsw;

use crate::error::Result;

/// Physical table id of the implicit document table behind one Valkey index.
pub const DOC_TABLE_ID: i64 = 1024;
/// Physical table id holding the per-field GIN posting spaces.
pub const GIN_TABLE_ID: i64 = 1025;
/// Physical table id holding the per-field HNSW graph spaces.
pub const HNSW_TABLE_ID: i64 = 1026;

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
  /// Selects one field tokenizer while keeping the index identity.
  #[inline]
  #[must_use]
  pub const fn with_tokenizer(self, tokenizer: TsConfig) -> Self {
    Self { tokenizer, ..self }
  }

  /// Projects the configuration onto the shared GIN engine.
  #[inline]
  #[must_use]
  pub const fn gin_config(self) -> GinConfig {
    GinConfig::new(self.phys_table_id, self.index_id, self.scope_id).with_tokenizer(self.tokenizer)
  }

  /// Builds the stateless GIN operator of one text field.
  pub fn gin(self) -> Result<ShardedGin> {
    Ok(ShardedGin::new(self.gin_config())?)
  }

  /// Builds the persisted HNSW descriptor of one vector field.
  #[inline]
  #[must_use]
  pub fn kv_hnsw(self) -> KvHnsw {
    KvHnsw {
      phys_table_id: HNSW_TABLE_ID,
      index_id: self.index_id,
      scope_id: self.scope_id,
    }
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
