//! Valkey 9 `FT.*` full-text search over the shared GIN engine.
//!
//! Search reuses the protocol-neutral `mcut` + `lexf` tokenizer and the shared
//! `anydb_fts` index identity instead of maintaining a second tokenizer.
//! Document and posting rows stay in the Valkey keyspace under versioned
//! sub-keys, and every key carries its owning index id.
//!
//! [`SearchEngine`] owns the schema registry and the resident posting, numeric,
//! tag and vector maps. [`SearchIndex`] mirrors those maps into row images
//! through [`SearchStore`], while [`ParsedQuery`] bounds the recursive
//! `FT.SEARCH` grammar and [`AggPipeline`] parses the `FT.AGGREGATE` stages.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod aggregate;
mod cfg;
mod document;
mod engine;
mod error;
mod expr;
mod index;
mod param;
mod query;
mod rank;
mod schema;
mod search;
mod value;
mod vector;

pub use aggregate::{
  AggPipeline, AggRow, AggStage, AggregateReply, ReduceFunc, ReduceSpec, aggregate,
};
pub use cfg::{DOC_TABLE_ID, SearchCfg, SearchStore, document_vector, parse_query};
pub use document::{Document, FieldValue};
pub use engine::{IndexInfo, SearchEngine};
pub use error::{Error, Result};
pub use expr::{BinOp, Expr, UnOp};
pub use index::SearchIndex;
pub use param::{ParamBag, ParamValue};
pub use query::{
  Bound, KnnClause, MAX_KNN_K, MAX_QUERY_DEPTH, MAX_QUERY_LEN, MAX_QUERY_NODE, MAX_QUERY_TOKEN,
  ParsedQuery, QueryExpr, TextKind,
};
pub use rank::ScoringMode;
pub use schema::{
  FieldKind, FieldSpec, IndexSchema, MAX_FIELD_CNT, MAX_INDEX_NAME_LEN, MAX_VECTOR_DIM,
};
pub use search::{
  Limit, ReturnSpec, SCORE_FIELD, SearchHit, SearchOption, SearchReply, SortOrder, SortSpec,
};
pub use value::AggValue;
pub use vector::{VectorAlgo, VectorMetric};
