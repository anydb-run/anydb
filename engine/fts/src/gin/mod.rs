//! Stateless sharded GIN posting lists over TiKV-compatible index keys.
//!
//! The engine is stateless: no document-id watermark, no resident posting
//! list, and no reload pass. Document numbers come from the cluster-wide
//! `anydb_autoid` `GinDoc` sequence, and every read or write runs through the
//! asynchronous `!Send` [`GinStore`] bound to the caller's transaction.
//!
//! The key layout, document set and online write path live in sibling modules;
//! this module only exposes the shared operator and re-exports the public API
//! under the historical `anydb_fts::gin::*` paths.

mod query;
mod write;

use anydb_base::KeyRange;
use anydb_fts_core::TsConfig;
pub use write::CompactReport;

use crate::error::Result;
pub use crate::{
  doc_set::DocSet,
  key::{CHUNK_BITS, CHUNK_DOC_CNT, CHUNK_MASK, GinConfig, GinKeySpace, ScanSpan},
  store::{GinDocAlloc, GinDocKey, GinStore, GinWriteKey, SCAN_PAGE, TiKvGinStore},
};

/// Stateless sharded posting-list operator.
pub struct ShardedGin {
  /// Index key space.
  key: GinKeySpace,
  /// Tokenizer applied by [`Self::insert_text`].
  tokenizer: TsConfig,
}

impl ShardedGin {
  /// Builds the operator over one index key space.
  pub fn new(cfg: GinConfig) -> Result<Self> {
    Ok(Self {
      key: GinKeySpace::new(cfg)?,
      tokenizer: cfg.tokenizer,
    })
  }

  /// Index metadata.
  #[inline]
  pub fn config(&self) -> GinConfig {
    self.key.config()
  }

  /// Index key space.
  #[inline]
  pub fn key(&self) -> &GinKeySpace {
    &self.key
  }

  /// Half-open range of every compressed shard of this index.
  pub fn chunk_range(&self) -> KeyRange {
    KeyRange::prefix_range(&self.key.chunk_prefix())
  }
}
