//! TiKV-aligned secondary indexes, clustered values, vector search and online
//! backfill.
//!
//! Keys are emitted in the exact shape TiKV 9 `IndexScanExecutor` expects:
//! `t{phys_id}_i{index_id}{scope?}{key columns}{handle?}`. Unique common
//! handles always use `IndexValueForClusteredIndexVersion1`, `NULLS DISTINCT`
//! demotes `NULL`-bearing keys to non-unique, and `INCLUDE` payloads stay
//! local because TiKV cannot decode value-resident columns.

mod error;
mod expr;
mod hnsw;
mod key;
mod online;
mod row;
mod spec;

pub use error::{Error, Result};
pub use expr::{EXPR_MAGIC, EXPR_VERSION, ExprPlan, compile_expr, encode_expr};
pub use hnsw::{
  ADJACENCY_TAG, DeltaQueue, Hnsw, KvHnsw, KvHnswIndex, TOMBSTONE_TAG, UpperLayerCache, VECTOR_TAG,
  VectorMetric, decode_adjacency, decode_vector, encode_adjacency, encode_vector,
};
pub use key::{
  CLUSTERED_VALUE_HEAD_LEN, DecodedKeyTail, FIRST_USER_PHYS_TABLE_ID, Handle, IndexEntry,
  IndexKeyBuf, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, ScalarValue, decode_unique_value,
  encode_key_col_into, encode_unique_value, index_key, index_key_into, index_prefix,
  index_prefix_into, index_range, validate_layout,
};
pub use online::{
  AdminCheckReport, EntryPair, KvMutation, Maintainer, admin_check_index, diff_entry_mutation_li,
  write_reorg_batch,
};
pub use row::Row;
pub use spec::{DecodedIndexEntry, IndexSpec, supports_tikv_index_pushdown};
