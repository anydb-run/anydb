//! Stateless KV-backed HNSW vector index.
//!
//! The module separates the distance kernel, the wire/key codec, the
//! deterministic level layout and the TiKV interaction so each can be reviewed
//! on its own. The authoritative state of an index lives in TiKV; the graph is
//! hydrated, merged and searched from a single snapshot.

mod codec;
mod graph;
mod kv;
mod metric;
mod quant;

/// Hard ceiling of the deterministic level assignment.
///
/// A 64-bit hash reaches zero after at most 64 divisions, so a larger
/// configured level could never be reached and only risks a corrupt row
/// stalling the descent loop.
pub(crate) const MAX_LEVEL_CAP: usize = 64;

pub use codec::{
  ADJACENCY_TAG, BACKFILL_TAG, DELTA_TAG, HANDLE_TAG, KvHnsw, META_TAG, REVERSE_TAG, TOMBSTONE_TAG,
  VECTOR_TAG, decode_adjacency, decode_vector, encode_adjacency, encode_vector,
};
pub use kv::{
  BackfillProgress, DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL,
  HandleSpace, KvHnswIndex, NODE_PROBE_MAX, NodeMappingProbe, NodeWrite, UpperLayerCache,
  probe_node_id,
};
pub use metric::VectorMetric;
pub use quant::QuantKind;
