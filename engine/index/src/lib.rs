//! TiKV-aligned secondary indexes, clustered values, vector search and online
//! backfill.
//!
//! Keys are emitted in the exact shape TiKV 9 `IndexScanExecutor` expects:
//! `t{phys_id}_i{index_id}{scope?}{key columns}{handle?}`. Unique integer
//! handles store raw big-endian bytes, non-unique integer handles append
//! `[INT_TAG, encode_i64(v)]`, unique common handles use
//! `IndexValueForClusteredIndexVersion1`, `NULLS DISTINCT` demotes
//! `NULL`-bearing keys to non-unique, and `INCLUDE` payloads stay local
//! because TiKV cannot decode value-resident columns.

/// Metrics label of one internal index request.
pub(crate) const INDEX_SOURCE: &str = "internal_index";

mod error;
mod expr;
mod expr_codec;
mod expr_sql;
mod global;
mod hnsw;
mod join;
mod key;
mod online;
mod row;
mod spec;

pub use error::{Error, Result};
pub use expr::{ExprPlan, compile_expr};
pub use expr_codec::{EXPR_MAGIC, EXPR_VERSION, encode_expr, encode_expr_with_params};
pub use expr_sql::{deparse_expr, remap_expr_slots};
pub use global::{
  GLOBAL_INDEX_VALUE_FRAME_LEN, GLOBAL_INDEX_VALUE_VERSION, GlobalIndexValue, PARTITION_ID_FLAG,
  decode_global_index_value, encode_global_index_value, is_global_index_value,
  rebind_global_index_value,
};
pub use hnsw::{
  ADJACENCY_TAG, BACKFILL_TAG, BackfillProgress, DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M,
  DEFAULT_HNSW_MAX_LEVEL, DELTA_TAG, HANDLE_TAG, HandleSpace, KvHnsw, KvHnswIndex, META_TAG,
  NODE_PROBE_MAX, NodeMappingProbe, NodeWrite, QuantKind, REVERSE_TAG, TOMBSTONE_TAG,
  UpperLayerCache, VECTOR_TAG, VectorMetric, decode_adjacency, decode_vector, encode_adjacency,
  encode_vector, probe_node_id,
};
pub use join::{IndexJoinRow, IndexNestedLoopJoin};
pub use key::{
  CLUSTERED_VALUE_HEAD_LEN, DecodedKeyTail, Handle, INDEX_INT_HANDLE_LEN, IndexEntry, IndexKeyBuf,
  LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, MAX_OLD_ENCODED_VALUE_LEN, ScalarValue,
  decode_index_tail, decode_unique_value, encode_key_col_into, encode_unique_value,
  encode_value_datum, hnsw_node_id, include_datum, index_key, index_key_into, index_prefix,
  index_prefix_into, index_range, key_datum, scalar, validate_layout,
};
pub use online::{KvMutation, Maintainer, diff_entry_mutation_li, write_reorg_batch};
pub use row::{Row, RowView};
pub use spec::{
  DecodedIndexEntry, IndexSpec, is_tikv_index_wire, supports_tikv_index_pushdown_type_li,
};
