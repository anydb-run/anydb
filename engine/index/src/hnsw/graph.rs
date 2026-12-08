//! Deterministic HNSW level layout shared by the merge and the search.
//!
//! The graph itself lives in TiKV; only the pure level-assignment functions
//! stay in memory. Every node derives its level from its identifier and the
//! immutable build parameters, so independent writers agree on the adjacency
//! rows a node owns without reading the graph first.

use crate::hnsw::MAX_LEVEL_CAP;

/// Maximum adjacency degree of one level; level zero keeps `2 * M`.
pub(crate) const fn degree_of(m: usize, layer: usize) -> usize {
  if layer == 0 { m * 2 } else { m }
}

/// Deterministic level assignment with a `1 / M` decay per level.
///
/// The level of a node is a pure function of its identifier and the build
/// parameters, so every node agrees on which adjacency rows a node owns
/// without reading the graph first.
pub(crate) fn level_of(id: u64, m: usize, max_level: usize) -> usize {
  let mut hash = ihash::hash64(&id.to_be_bytes());
  let m = m.max(2) as u64;
  let max_level = max_level.min(MAX_LEVEL_CAP);
  let mut level = 0;
  while level < max_level && hash != 0 && hash.is_multiple_of(m) {
    level += 1;
    hash /= m;
  }
  level
}
