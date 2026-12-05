//! Stateless KV-backed HNSW vector index.
//!
//! The module separates the distance kernel, the wire/key codec, the
//! in-memory graph builder and the TiKV interaction so each can be reviewed on
//! its own. The authoritative state of an index lives in TiKV; the graph is
//! hydrated, merged and searched from a single snapshot.

mod codec;
mod graph;
mod kv;
mod metric;

pub use codec::{
  ADJACENCY_TAG, DELTA_TAG, KvHnsw, META_TAG, TOMBSTONE_TAG, VECTOR_TAG, decode_adjacency,
  decode_vector, encode_adjacency, encode_vector,
};
pub use graph::Hnsw;
pub use kv::{
  DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, DeltaQueue, KvHnswIndex,
  UpperLayerCache,
};
pub use metric::VectorMetric;
