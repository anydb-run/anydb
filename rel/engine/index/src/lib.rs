//! Secondary indexes, clustered values, vector search and online backfill.
//!
//! Keys are emitted in the layout `t{phys_id}_i{index_id}{key columns}{handle?}`.
//! Unique integer handles store raw big-endian bytes, non-unique integer
//! handles append `[INT_TAG, encode_i64(v)]`, unique common handles use
//! `IndexValueForClusteredIndexVersion1`, `NULLS DISTINCT` demotes
//! `NULL`-bearing keys to non-unique, and `INCLUDE` payloads stay local.

mod error;
#[cfg(feature = "expr-index")]
mod expr;
#[cfg(feature = "expr-index")]
mod expr_codec;
#[cfg(feature = "expr-index")]
mod expr_func_wire;
#[cfg(feature = "expr-index")]
mod expr_sql;
mod hnsw;
mod key;
mod online;
mod row;
mod spec;
mod spec_layout;

#[cfg(feature = "expr-index")]
pub use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
pub use error::{Error, Result};
#[cfg(feature = "expr-index")]
pub use expr::{ExprPlan, compile_expr, compile_expr_slice};
#[cfg(feature = "expr-index")]
pub use expr_codec::{encode_expr, encode_expr_with_params, is_binary_expr};
#[cfg(feature = "expr-index")]
pub use expr_sql::{deparse_expr, remap_expr_slots};
pub use hnsw::{
  ADJACENCY_TAG, DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, DELTA_TAG,
  HANDLE_TAG, HNSW_EF_CONSTRUCTION_MAX, HNSW_EF_CONSTRUCTION_MIN, HNSW_M_MAX, HNSW_M_MIN,
  HandleSpace, HnswKindConfig, HnswStoredKind, KvHnsw, KvHnswIndex, KvHnswQuery, META_TAG,
  NodeLayers, NodeWrite, REVERSE_TAG, VECTOR_TAG, VectorMetric, decode_hnsw_kind_raw,
  decode_node_layer, decode_node_layers, decode_vector, encode_hnsw_kind_raw, encode_node_layers,
  encode_vector, try_encode_hnsw_kind_raw,
};
pub use key::{
  Handle, HandleRef, INDEX_INT_HANDLE_LEN, IndexEntry, IndexKeyBuf, LOCAL_INCLUDE_TAG,
  LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue, decode_index_tail, decode_index_tail_ref,
  decode_unique_value, encode_key_col_into, encode_unique_value, encode_value_datum, hnsw_node_id,
  include_datum, index_key_order_preserving, index_prefix, index_prefix_into, index_range,
  key_datum, validate_layout,
};
pub use online::{
  KvMutation, Maintainer, diff_entry_mutation_li, write_reorg_batch, write_reorg_batch_txn,
};
pub use row::{Row, RowView};
pub use spec::{DecodedIndexEntry, IndexSpec};
