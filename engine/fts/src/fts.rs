//! Multilingual full-text search kernel re-exported from `anydb_fts_core`.
//!
//! Combines `mcut::MCUT` (`CutMode::Search`) segmentation with `lexf`
//! morphological expansion while preserving 1-based token positions for
//! `<->` / `<N>` phrase verification and binary-searchable lexeme lists.

pub use anydb_fts_core::{
  POSITION_MAX, TsConfig, TsLexeme, TsQuery, TsVector, WEIGHT_A, WEIGHT_B, WEIGHT_C, WEIGHT_D,
  WEIGHT_DEFAULT, eval_tsvector_match, parse_or_build_query, parse_or_tokenize_vector,
  phraseto_tsquery, plainto_tsquery, to_tsquery, to_tsvector, ts_rank, ts_rank_cd,
  websearch_to_tsquery,
};
