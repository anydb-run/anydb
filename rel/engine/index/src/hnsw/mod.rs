//! Stateless KV-backed HNSW vector index.
//!
//! The module separates the distance kernel, the wire/key codec, the
//! deterministic level layout and the KV interaction so each can be reviewed
//! on its own. The authoritative state of an index lives in the KV store; the
//! graph is hydrated, merged and searched from a single snapshot.

mod codec;
mod graph;
mod kind;
mod kv;
mod metric;

/// Hard ceiling of the deterministic level assignment.
///
/// A 64-bit hash reaches zero after at most 64 divisions, so a larger
/// configured level could never be reached and only risks a corrupt row
/// stalling the descent loop.
pub(crate) const MAX_LEVEL_CAP: usize = 64;

pub use codec::{
  ADJACENCY_TAG, DELTA_TAG, HANDLE_TAG, KvHnsw, META_TAG, NodeLayers, REVERSE_TAG, VECTOR_TAG,
  decode_node_layer, decode_node_layers, decode_vector, encode_node_layers, encode_vector,
};
pub use kind::{
  HNSW_EF_CONSTRUCTION_MAX, HNSW_EF_CONSTRUCTION_MIN, HNSW_M_MAX, HNSW_M_MIN, HnswKindConfig,
  HnswStoredKind, decode_hnsw_kind_raw, encode_hnsw_kind_raw, try_encode_hnsw_kind_raw,
};
pub use kv::{
  DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, HandleSpace, KvHnswIndex,
  KvHnswQuery, NodeWrite,
};
pub use metric::VectorMetric;
