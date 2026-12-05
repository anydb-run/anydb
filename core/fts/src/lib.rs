//! Multilingual full-text search kernel backed by `mcut` and `lexf`.
//!
//! Combines `mcut::MCUT` (`CutMode::Search`) segmentation with `lexf`
//! morphological expansion and query normalization so documents in any language
//! index both their canonical surface form and algorithmic roots at the exact
//! same 1-based token position (`<->` / `<N>` phrase distance stays intact).

mod config;
mod error;
mod parser;
mod query;
mod rank;
mod vector;

pub use config::TsConfig;
pub use error::TsError;
pub use parser::{
  eval_tsvector_match, parse_or_build_query, parse_or_tokenize_vector, phraseto_tsquery,
  plainto_tsquery, to_tsquery, websearch_to_tsquery,
};
pub use query::{TsQuery, WeightMask};
pub use rank::{ts_rank, ts_rank_cd};
pub use vector::{POSITION_MAX, TsLexeme, TsVector, WEIGHT_A, WEIGHT_B, WEIGHT_D, tokenize_each};

/// Tokenizes `text` under `cfg` into a multilingual [`TsVector`].
pub fn to_tsvector(text: &str, cfg: TsConfig) -> TsVector {
  TsVector::from_text(text, cfg)
}
