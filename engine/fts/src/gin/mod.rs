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
mod scan;
mod write;

use std::cell::RefCell;

use anydb_base::KeyRange;
use anydb_fts_core::TsConfig;
pub use query::EvalOp;
use write::PendingCounter;
pub use write::{
  CompactReport, DELTA_CANDIDATE_CNT, DELTA_COMPACT_CNT, DELTA_GEN_BITS, generation_of,
};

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
  /// Delta rows appended per lexeme since its last fold, in escaped form.
  ///
  /// The write path increments the counter of every lexeme it touched and
  /// folds a lexeme once the counter passes [`DELTA_COMPACT_CNT`]. The counter
  /// keeps folding deterministic without one range scan per write and without
  /// depending on the document number, so a reused or direct-int document id
  /// gets the same coverage. The structure is capped: past the cap the
  /// lowest-count lexemes are dropped, and an evicted lexeme simply restarts
  /// counting, which only delays a fold and never skips one for good.
  pending: RefCell<PendingCounter>,
}

impl ShardedGin {
  /// Builds the operator over one index key space.
  pub fn new(cfg: GinConfig) -> Result<Self> {
    Ok(Self {
      key: GinKeySpace::new(cfg)?,
      tokenizer: cfg.tokenizer,
      pending: RefCell::new(PendingCounter::default()),
    })
  }

  /// Builds the operator under an owner-supplied logical keyspace prefix.
  ///
  /// A non-SQL engine passes `v{org}{db}V{ver}` so its posting rows stay in
  /// their own org/GC domain instead of a SQL physical-table keyspace.
  pub fn with_prefix(cfg: GinConfig, prefix: impl Into<Vec<u8>>) -> Result<Self> {
    Ok(Self {
      key: GinKeySpace::with_prefix(cfg, prefix)?,
      tokenizer: cfg.tokenizer,
      pending: RefCell::new(PendingCounter::default()),
    })
  }

  /// Replaces the SQL physical-table prefix with a logical keyspace prefix.
  pub fn with_logical_prefix(self, prefix: impl Into<Vec<u8>>) -> Result<Self> {
    Self::with_prefix(self.key.config(), prefix)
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
